"""
What the Antithesis drivers share - TODO 1057.

- `check`: an Antithesis `always` assertion that also counts locally, so a
  driver run outside Antithesis exits 1 when one fails.
- `Cluster`: sends a command to the leader of a space's group and follows
  NOTLEADER. It retries TRYAGAIN and "no leader is known yet" a bounded number
  of times, then gives up.
- `Ledger`: what each driver asked for and what the cluster acknowledged. One
  file per process under /ledger, so the eventually_ and finally_ checks can
  read every driver's writes after the drivers have stopped.
- `History`: each operation's start, end and result, for the linearizability
  check in listcheck.py - TODO 1065. One file per process under /history.

Clients use socket_timeout=None and no retry. redis-py's own retry resends on a
new connection, and a write sent twice would make the ledger wrong.
"""
import atexit
import glob
import json
import os
import re
import sys
import time

import redis
from redis.backoff import NoBackoff
from redis.retry import Retry

try:
    from antithesis import assertions as _sdk
    from antithesis import random as _rnd
    from antithesis import lifecycle as _life
except ImportError:  # the SDK is in the workload image; this is for a bare checkout
    _sdk = _rnd = _life = None

PORT = 14000
VOTERS = os.environ.get("VOTERS", "n1,n2,n3").split(",")
SPARE = os.environ.get("SPARE", "n4")
LEDGER_DIR = os.environ.get("LEDGER_DIR", "/ledger")
HISTORY_DIR = os.environ.get("HISTORY_DIR", "/history")

# the spaces the drivers write, each its own Raft group
KV = "kv"
READS = "reads"
LOCKS = "locks"
LISTS = "lists"
TX = "tx"
STRUCTS = "structs"
QUEUES = "queues"
SPACES = (KV, READS, LOCKS, LISTS, TX, STRUCTS, QUEUES)
TX_ACCOUNTS = 16
TX_INITIAL = 1000

_failed = []


def _exit_status():
    if _failed:
        print("FAILED: %d check(s): %s" % (len(_failed), "; ".join(sorted(set(_failed)))), flush=True)
        os._exit(1)


atexit.register(_exit_status)


def check(ok, message, details=None):
    """an invariant: Antithesis's `always`, and a local failure"""
    ok = bool(ok)
    if _sdk:
        _sdk.always(ok, message, details or {})
    if not ok:
        _failed.append(message)
        print("FAIL: %s %s" % (message, details or ""), flush=True)


def sometimes(ok, message, details=None):
    """a state the run should reach at least once; only Antithesis counts it"""
    if _sdk:
        _sdk.sometimes(bool(ok), message, details or {})


def reachable(message, details=None):
    if _sdk:
        _sdk.reachable(message, details or {})


def setup_complete(details=None):
    if _life:
        _life.setup_complete(details or {})
    print("setup complete", details or "", flush=True)


def rand_int(n):
    """0 <= r < n, from Antithesis's source when there is one, so runs replay"""
    if _rnd:
        return _rnd.get_random() % n
    import random
    return random.randrange(n)


def client(host, space=None):
    c = redis.Redis(host=host, port=PORT, single_connection_client=True,
                    socket_timeout=None, socket_connect_timeout=5,
                    decode_responses=True, retry=Retry(NoBackoff(), 0))
    if space:
        c.execute_command("USE", space)
    return c


def info(host):
    return client(host).execute_command("CLUSTER", "INFO")


def group_lines(host):
    return [l for l in info(host) if l.startswith("group ")]


def group_lines_for(host, space):
    """all group lines belonging to `space` (more than one once split) - TODO 1169"""
    token = " spaces %s" % space
    out = []
    for l in group_lines(host):
        pos = l.find(token)
        if pos == -1:
            continue
        end = pos + len(token)
        if end == len(l) or l[end] == " ":
            out.append(l)
    return out


def group_line(host, space):
    lines = group_lines_for(host, space)
    return lines[0] if lines else ""


def node_id(host):
    """
    The node's id. REPLNODE answers one string, "<id> <incarnation> <seq>
    <unpublished>", and the id is its first word - TODO 1061.
    """
    return str(client(host).execute_command("REPLNODE")).split()[0]


def is_member(host):
    """
    True while the cluster space holds the node's record. JOIN writes it and
    REMOVE deletes it. A removed node still lists its groups in CLUSTER INFO,
    with the applied index it stopped at, so those lines don't say it's in.
    """
    status, reply = Cluster("cluster").call("EXISTS", "node:" + node_id(host), write=False)
    return status == OK and int(reply) == 1


def field(line, name):
    m = re.search(r"\b%s (\d+)" % re.escape(name), line)
    return int(m.group(1)) if m else -1


# what a call can come back as
OK, REFUSED, UNKNOWN = "ok", "refused", "unknown"


class Cluster:
    """
    Commands to the leader of one space's group. A connection per node, reused,
    with the space selected on it. `call` answers (OK, reply), (REFUSED, error)
    when the command certainly didn't happen, or (UNKNOWN, error) when it may
    have.
    """

    ATTEMPTS = 200

    def __init__(self, space, hosts=None):
        self.space = space
        self.hosts = list(hosts or VOTERS)
        self.target = self.hosts[rand_int(len(self.hosts))]
        self.errors = []
        self.conns = {}

    def conn(self, host):
        c = self.conns.get(host)
        if c is None:
            c = client(host, self.space)
            self.conns[host] = c
        return c

    def drop(self, host):
        c = self.conns.pop(host, None)
        if c is not None:
            try:
                c.close()
            except Exception:
                pass

    def next_host(self):
        i = self.hosts.index(self.target) if self.target in self.hosts else -1
        self.target = self.hosts[(i + 1) % len(self.hosts)]

    def call(self, *cmd, write=True):
        """
        (status, reply). self.errors holds every error this call met, retried
        ones too, so a history can say why - TODO 1067.
        """
        last = None
        self.errors = []
        for _ in range(self.ATTEMPTS):
            host = self.target
            try:
                return OK, self.conn(host).execute_command(*cmd)
            except redis.ResponseError as e:
                text = str(e)
                if isinstance(e, redis.exceptions.TryAgainError):
                    text = "TRYAGAIN " + text      # redis-py drops the word
                last = text
                self.errors.append(text)
                m = re.match(r"NOTLEADER ([A-Za-z0-9_.-]+):(\d+)", text)
                if m:
                    sometimes(m.group(1) != host, "a request followed NOTLEADER to another node",
                              {"from": host, "to": m.group(1)})
                    self.target = m.group(1)
                    continue
                if text.startswith("UNKNOWN"):
                    reachable("the cluster answered UNKNOWN to a request", {"host": host, "error": text})
                    return UNKNOWN, text
                if text.startswith("NOTLEADER") or text.startswith("TRYAGAIN"):
                    # an election or a catch-up in progress
                    reachable("a request was told to wait for a leader or a catch-up",
                              {"host": host, "error": text})
                    time.sleep(0.05)
                    continue
                return REFUSED, text       # the command itself was refused
            except (redis.ConnectionError, redis.TimeoutError, OSError) as e:
                last = "%s: %s" % (type(e).__name__, e)
                self.errors.append(last)
                self.drop(host)
                if write:
                    reachable("a write lost its connection before the reply", {"host": host})
                    return UNKNOWN, last   # it may have reached the log
                self.next_host()
                time.sleep(0.05)
        return REFUSED, "gave up after %d attempts: %s" % (self.ATTEMPTS, last)


class Ledger:
    """
    One file per driver process. Each line is one record, written with a single
    O_APPEND write and fsynced, so a driver killed mid-run leaves whole lines:

      I <space> <key> <value>    intent: about to send this write
      A <space> <key> <value>    acknowledged
      L <space> <lock> <token> <owner>   a lock grant
    """

    def __init__(self, name):
        os.makedirs(LEDGER_DIR, exist_ok=True)
        path = os.path.join(LEDGER_DIR, "%s-%d-%d.log" % (name, os.getpid(), time.time_ns()))
        self.fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o644)

    def record(self, *fields):
        os.write(self.fd, (" ".join(str(f) for f in fields) + "\n").encode())
        os.fsync(self.fd)

    def intent(self, space, key, value):
        self.record("I", space, key, value)

    def acked(self, space, key, value):
        self.record("A", space, key, value)

    def grant(self, space, lock, token, owner):
        self.record("L", space, lock, token, owner)

    def hcounter_intent(self, space, key, field, value):
        self.record("HI", space, key, field, value)

    def hcounter_acked(self, space, key, field, value):
        self.record("HA", space, key, field, value)

    def zmember(self, space, key, member, score):
        self.record("Z", space, key, member, score)

    def queued(self, space, queue_name, msg):
        self.record("Q", space, queue_name, msg)


class History:
    """
    Operations as a Jepsen-style history - TODO 1065. One file per driver
    process. Each line is one JSON event, written with a single O_APPEND write
    and fsynced:

      {"t": ns, "p": process, "type": "invoke", "f": "append", "k": key, "v": value}
      {"t": ns, "p": process, "type": "ok", "f": "read", "k": key, "v": [...]}
      {"t": ns, "p": process, "type": "fail", "f": "read", "k": key, "v": null,
       "why": ["TRYAGAIN ...", ...]}

"why", on a completion, lists the errors the call met, retried ones too -
TODO 1067. A run of one error is one entry, with " [xN]" when N > 1. It's
left out when there were none.

    "t" is CLOCK_MONOTONIC. Every driver runs in the workload container, so
    every file shares the one clock. The type of a completion is "ok" (it
    happened), "fail" (it certainly didn't) or "info" (it may have). After
    "info" the process takes a new name, as in Jepsen: the old one may still
    have an operation in flight.
    """

    def __init__(self, name):
        os.makedirs(HISTORY_DIR, exist_ok=True)
        self.base = "%s-%d-%d" % (name, os.getpid(), time.time_ns())
        self.n = 0
        self.process = self.base
        path = os.path.join(HISTORY_DIR, self.base + ".jsonl")
        self.fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o644)

    @staticmethod
    def runs(errors):
        """["a", "a", "b"] -> ["a [x2]", "b"]"""
        out = []
        for e in errors:
            if out and out[-1][0] == e:
                out[-1][1] += 1
            else:
                out.append([e, 1])
        return [e if n == 1 else "%s [x%d]" % (e, n) for e, n in out]

    def event(self, kind, f, key, value, why=None):
        e = {"t": time.monotonic_ns(), "p": self.process, "type": kind, "f": f, "k": key, "v": value}
        if why:
            e["why"] = self.runs(why)
        os.write(self.fd, (json.dumps(e) + "\n").encode())
        os.fsync(self.fd)
        if kind == "info":
            self.n += 1
            self.process = "%s.%d" % (self.base, self.n)

    def invoke(self, f, key, value=None):
        self.event("invoke", f, key, value)

    def complete(self, status, reply, f, key, value=None, why=None):
        """
        status and reply are Cluster.call's answer. A refusal is a "fail" only
        when the cluster refused the command itself. Giving up after the
        NOTLEADER and TRYAGAIN retries says nothing about the earlier tries.
        """
        if status == OK:
            kind = "ok"
        elif status == REFUSED and not str(reply).startswith("gave up"):
            kind = "fail"
        else:
            kind = "info"
        self.event(kind, f, key, value, why)


def read_ledgers():
    """every driver's records: (intents, acked, grants). intents and acked map
    (space, key) to a set of values; grants is a list of (space, lock, token, owner)"""
    intents, acked, grants = {}, {}, []
    for path in sorted(glob.glob(os.path.join(LEDGER_DIR, "*.log"))):
        with open(path) as f:
            for line in f:
                if not line.endswith("\n"):
                    continue               # cut short by a kill
                p = line.split()
                if p[0] == "I" and len(p) == 4:
                    intents.setdefault((p[1], p[2]), set()).add(p[3])
                elif p[0] == "A" and len(p) == 4:
                    acked.setdefault((p[1], p[2]), set()).add(p[3])
                elif p[0] == "L" and len(p) == 5:
                    grants.append((p[1], p[2], int(p[3]), p[4]))
    return intents, acked, grants


def read_extra_ledgers():
    """ledger records from structs and queue drivers:
    (h_intents, h_acked, z_acked, q_acked)."""
    h_intents, h_acked, z_acked, q_acked = {}, {}, {}, {}
    for path in sorted(glob.glob(os.path.join(LEDGER_DIR, "*.log"))):
        with open(path) as f:
            for line in f:
                if not line.endswith("\n"):
                    continue
                p = line.split()
                if p[0] == "HI" and len(p) == 5:
                    h_intents.setdefault((p[1], p[2], p[3]), set()).add(int(p[4]))
                elif p[0] == "HA" and len(p) == 5:
                    h_acked.setdefault((p[1], p[2], p[3]), set()).add(int(p[4]))
                elif p[0] == "Z" and len(p) == 5:
                    z_acked[(p[1], p[2], p[3])] = float(p[4])
                elif p[0] == "Q" and len(p) == 4:
                    q_acked.setdefault((p[1], p[2]), set()).add(p[3])
    return h_intents, h_acked, z_acked, q_acked


def should_continue(n, limit, stop_path=None):
    """True while a driver should keep running: until stop_path exists when
    set, otherwise until n reaches limit."""
    if stop_path:
        return not os.path.exists(stop_path)
    return n < limit


def wait_until(f, attempts=600, pause=0.1):
    """f() until it's true, for a bounded number of tries. The cluster has no
    hook to wait on for "every member has applied the log", so this polls"""
    for _ in range(attempts):
        try:
            if f():
                return True
        except (redis.RedisError, OSError):
            pass
        time.sleep(pause)
    return False


def say(*args):
    print(*args, flush=True)
    sys.stdout.flush()
