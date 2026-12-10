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


def main():
    with tempfile.TemporaryDirectory() as d:
        calls = os.path.join(d, "calls")
        fake = os.path.join(d, "docker")
        with open(fake, "w") as f:
            f.write('#!/bin/sh\necho "$*" >> "%s"\n' % calls)
        os.chmod(fake, os.stat(fake).st_mode | stat.S_IEXEC)
        env = dict(os.environ, PATH=d + os.pathsep + os.environ["PATH"])
        r = subprocess.run([sys.executable, NEMESIS, "--seed", "1071", "--count", str(COUNT),
                            "--nodes", "a,b", "--hold", "0,0", "--gap", "0,0"],
                           env=env, capture_output=True, text=True, timeout=600)
        out = r.stdout.splitlines()
    faults = [l for l in out if " #" in l and " healed " not in l]
    healed = [l for l in out if " #" in l and " healed " in l]
    ok = (r.returncode == 0 and len(faults) == COUNT and len(healed) == COUNT
          and out and out[-1].endswith("stopped after %d faults" % COUNT)
          and any(l.endswith("healed a,b") for l in out))
    print("  %-66s %s" % ("the nemesis stops by itself after --count %d faults (%d done, %d healed)"
                          % (COUNT, len(faults), len(healed)), "pass" if ok else "FAIL"))
    if not ok:
        print("    exit %d\n    %s\n    %s" % (r.returncode, "\n    ".join(out), r.stderr.strip()))
        print("nemesis selftest: FAILED")
        return 1
    print("nemesis selftest: passed")
    return 0


if __name__ == "__main__":
    sys.exit(main())
