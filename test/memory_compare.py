"""Phase 6 (TODO 1113): check a memory_baseline.py run against saved limits.

memory_baseline.py asserts the exact counters itself. This checks the figures
that depend on the host, against test/memory-limits.json:

  - each command's heap peak in every round after the first. The first round
    grows buffers that later rounds reuse, so it is not judged.
  - settled used_memory in each round, no more than the allowed growth above
    the first round.

Latency is printed, not judged. The limits name no latency yet.

A case or command with no limit fails, so a new one gets a limit before it is
trusted. A run with fewer than two rounds is refused. A run of a build type the
limits were not set for is skipped.

    python3 test/memory_compare.py run.json [--limits test/memory-limits.json]

Exit status: 0 pass or skipped, 1 a limit was broken, 2 the run cannot be judged.
"""
import argparse
import json
from pathlib import Path
import sys

IGNORED = ('hello',)    # the client's handshake, not part of the work


def shape(row):
    return ' '.join(str(row[k]) for k in ('case', 'entries', 'value_bytes') if k in row)


def judge(run, limits):
    """Yield (ok, case, figure, value, limit) for each figure checked."""
    cases = limits['cases']
    for row in run['results']:
        label = shape(row)
        rounds = row['rounds']
        if label not in cases:
            yield False, label, 'no limits for this case', '', ''
            continue
        case = cases[label]
        peaks = case.get('heap_peak_bytes', {})
        for r in rounds[1:]:
            for command, value in r['heap_peak_bytes'].items():
                if command in IGNORED:
                    continue
                figure = 'heap_peak %s round %d' % (command, r['round'])
                if command not in peaks:
                    yield False, label, figure + ': no limit', value, ''
                else:
                    yield value <= peaks[command], label, figure, value, peaks[command]
        growth = case.get('settled_growth_bytes', limits['settled_growth_bytes'])
        first = rounds[0]['settled']['used_memory']
        worst = max(rounds, key=lambda r: r['settled']['used_memory'])
        grew = worst['settled']['used_memory'] - first
        yield grew <= growth, label, 'used_memory growth to round %d' % worst['round'], grew, growth


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('run', type=Path)
    parser.add_argument('--limits', type=Path, default=Path(__file__).with_name('memory-limits.json'))
    args = parser.parse_args()
    run = json.loads(args.run.read_text())
    limits = json.loads(args.limits.read_text())

    build = run.get('server', {}).get('barch_build_type')
    if build != limits['build_type']:
        print('skipped: the limits are for %s builds, this run is %s' % (limits['build_type'], build))
        return 0
    for row in run['results']:
        if len(row.get('rounds') or []) < 2:
            print('cannot judge %s: it needs --rounds 2 or more' % shape(row), file=sys.stderr)
            return 2

    broken = 0
    print('| Case | Figure | Value | Limit | |')
    print('| --- | --- | ---: | ---: | --- |')
    for ok, label, figure, value, limit in judge(run, limits):
        broken += not ok
        fmt = lambda x: f'{x:,}' if isinstance(x, int) else str(x)
        print(f'| {label} | {figure} | {fmt(value)} | {fmt(limit)} | {"pass" if ok else "FAIL"} |')
    for row in run['results']:
        print('%s: p99 %s us, %s ops/s (not judged)' % (
            shape(row), [r['p99_us'] for r in row['rounds']], [r['ops_per_s'] for r in row['rounds']]))
    print('%d broken' % broken)
    return 1 if broken else 0


if __name__ == '__main__':
    sys.exit(main())
