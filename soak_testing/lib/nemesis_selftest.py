"""
nemesis.py --count against a fake docker - TODO 1071.

A soak round lasts until the nemesis has done --count faults. This runs the
nemesis with a docker that only logs its arguments, and holds and gaps of
zero. It must stop by itself after exactly that many faults, each one healed,
and heal every node on the way out. soak.sh runs it before any cluster starts.

    python3 nemesis_selftest.py
"""
import os
import stat
import subprocess
import sys
import tempfile

HERE = os.path.dirname(os.path.abspath(__file__))
NEMESIS = os.path.join(HERE, "..", "nemesis.py")
COUNT = 3


def run_case(name, extra_args, nodes, count):
    with tempfile.TemporaryDirectory() as d:
        calls = os.path.join(d, "calls")
        fake = os.path.join(d, "docker")
        with open(fake, "w") as f:
            # Return a fake IP for `docker inspect` so iptables rules actually run.
            f.write('#!/bin/sh\n'
                    'echo "$*" >> "%s"\n'
                    'case "$1" in inspect) echo "10.0.0.2" ;; esac\n' % calls)
        os.chmod(fake, os.stat(fake).st_mode | stat.S_IEXEC)
        env = dict(os.environ, PATH=d + os.pathsep + os.environ["PATH"])
        r = subprocess.run([sys.executable, NEMESIS, "--seed", "1071", "--count", str(count),
                            "--nodes", nodes, "--hold", "0,0", "--gap", "0,0"] + extra_args,
                           env=env, capture_output=True, text=True, timeout=600)
        out = r.stdout.splitlines()
        logged = open(calls).read() if os.path.exists(calls) else ""
    faults = [l for l in out if " #" in l and " healed " not in l]
    healed = [l for l in out if " #" in l and " healed " in l]
    ok = (r.returncode == 0 and len(faults) == count and len(healed) == count
          and out and out[-1].endswith("stopped after %d faults" % count)
          and any(l.endswith("healed " + nodes) for l in out))
    print("  %-66s %s" % ("%s (%d done, %d healed)" % (name, len(faults), len(healed)),
                          "pass" if ok else "FAIL"))
    if not ok:
        print("    exit %d\n    %s\n    %s" % (r.returncode, "\n    ".join(out), r.stderr.strip()))
    return ok, logged


def main():
    ok1, _ = run_case("the nemesis stops by itself after --count %d faults" % COUNT,
                      [], "a,b", COUNT)
    ok2, logged = run_case("split, asymmetric and overlap faults run and heal",
                           ["--faults", "split,asymmetric,overlap"], "n1,n2,n3,n4", 6)
    ok3 = ("iptables -A INPUT" in logged and "iptables -F INPUT" in logged)
    print("  %-66s %s" % ("partition faults apply and flush iptables", "pass" if ok3 else "FAIL"))
    ok4, logged2 = run_case("kill-leader and reorder faults run and heal",
                            ["--faults", "kill-leader,reorder"], "n1,n2,n3,n4", 6)
    ok5 = ("reorder 25% 50%" in logged2 and "kill -s KILL" in logged2)
    print("  %-66s %s" % ("kill-leader kills and reorder configures netem", "pass" if ok5 else "FAIL"))
    if not (ok1 and ok2 and ok3 and ok4 and ok5):
        print("nemesis selftest: FAILED")
        return 1
    print("nemesis selftest: passed")
    return 0


if __name__ == "__main__":
    sys.exit(main())
