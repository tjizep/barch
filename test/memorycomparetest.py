"""
memory_compare.py checks a memory_baseline.py run against saved limits - TODO 1113.

The runs here are made up, so each verdict is known. No server runs.

Checks:
  - a run within its limits passes
  - a heap peak over its limit after the first round fails, and names the
    case and the command
  - a heap peak over its limit in the first round only passes: the first
    round grows buffers that later rounds reuse
  - settled used_memory more than the allowed growth above the first round
    fails
  - a case with no limits fails, and so does a command with no limit
  - a run with one round is refused: it has no later rounds to check
  - a run of another build type is skipped, not failed
"""
import copy
import json
import os
import subprocess
import sys
import tempfile

HERE = os.path.dirname(os.path.abspath(__file__))
COMPARE = os.path.join(HERE, "memory_compare.py")

LIMITS = {
    "build_type": "Release",
    "settled_growth_bytes": 32768,
    "cases": {
        "get 32 128": {"heap_peak_bytes": {"get": 100}},
        "batch 128 128": {"heap_peak_bytes": {"mget": 13312, "mset": 3072}},
    },
}


def round_of(number, used, peaks):
    return {"round": number, "ops_per_s": 1.0, "median_us": 1.0, "p99_us": 2.0,
            "heap_peak_bytes": peaks, "settled": {"used_memory": used}}


def row(case, entries, size, rounds):
    return {"case": case, "entries": entries, "value_bytes": size, "rounds": rounds}


def good_run():
    return {
        "server": {"barch_build_type": "Release"},
        "results": [
            row("get", 32, 128, [round_of(0, 1000, {"get": 100, "hello": 999999}),
                                 round_of(1, 1000, {"get": 100}),
                                 round_of(2, 1001, {"get": 90})]),
            row("batch", 128, 128, [round_of(0, 5000, {"mget": 50872, "mset": 3072}),
                                    round_of(1, 5000, {"mget": 13312, "mset": 3072}),
                                    round_of(2, 5000, {"mget": 13312, "mset": 3072})]),
        ],
    }


failures = 0


def check(ok, what):
    global failures
    print("  %-74s %s" % (what, "pass" if ok else "FAIL"), flush=True)
    if not ok:
        failures += 1


def compare(run, limits=LIMITS):
    with tempfile.TemporaryDirectory() as d:
        rp, lp = os.path.join(d, "run.json"), os.path.join(d, "limits.json")
        with open(rp, "w") as f:
            json.dump(run, f)
        with open(lp, "w") as f:
            json.dump(limits, f)
        p = subprocess.run([sys.executable, COMPARE, rp, "--limits", lp],
                           capture_output=True, text=True)
        return p.returncode, p.stdout + p.stderr


def main():
    code, out = compare(good_run())
    check(code == 0, "a run within its limits passes (%d)" % code)

    run = good_run()
    run["results"][1]["rounds"][2]["heap_peak_bytes"]["mget"] = 13313
    code, out = compare(run)
    check(code == 1, "a heap peak one byte over in round 2 fails (%d)" % code)
    check("batch 128 128" in out and "mget" in out, "the failure names the case and the command")

    # good_run's round 0 has MGET at 50,872 against a limit of 13,312
    code, out = compare(good_run())
    check(code == 0, "a first round over the limit is not judged (%d)" % code)

    run = good_run()
    run["results"][0]["rounds"][2]["settled"]["used_memory"] = 1000 + 32769
    code, out = compare(run)
    check(code == 1, "settled used_memory 32,769 above round 0 fails (%d)" % code)
    check("used_memory" in out, "the failure names used_memory")

    run = good_run()
    run["results"][0]["rounds"][1]["settled"]["used_memory"] = 1000 + 32768
    code, out = compare(run)
    check(code == 0, "settled used_memory exactly at the limit passes (%d)" % code)

    run = good_run()
    run["results"].append(row("zunion", 32, "", [round_of(0, 1, {"zunion": 1}),
                                                 round_of(1, 1, {"zunion": 1})]))
    del run["results"][-1]["value_bytes"]
    code, out = compare(run)
    check(code == 1, "a case with no limits fails (%d)" % code)
    check("zunion 32" in out, "the failure names the case")

    run = good_run()
    run["results"][0]["rounds"][1]["heap_peak_bytes"]["set"] = 1
    code, out = compare(run)
    check(code == 1, "a command with no limit fails (%d)" % code)

    run = good_run()
    for r in run["results"]:
        r["rounds"] = r["rounds"][:1]
    code, out = compare(run)
    check(code == 2, "a run with one round is refused (%d)" % code)

    run = good_run()
    del run["results"][0]["rounds"]
    code, out = compare(run)
    check(code == 2, "a run without rounds is refused (%d)" % code)

    run = good_run()
    run["server"]["barch_build_type"] = "Debug"
    run["results"][1]["rounds"][2]["heap_peak_bytes"]["mget"] = 10 ** 9
    code, out = compare(run)
    check(code == 0 and "skip" in out.lower(), "another build type is skipped (%d)" % code)

    limits = copy.deepcopy(LIMITS)
    limits["cases"]["get 32 128"]["settled_growth_bytes"] = 0
    code, out = compare(good_run(), limits)
    check(code == 1, "a case can set its own settled growth limit (%d)" % code)

    print("%d failures" % failures)
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
