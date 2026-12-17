"""Phase 6 (TODO 1107): the spread of repeated memory_baseline.py runs.

Give it the JSON files from several runs of the same build on the same host. It
prints the low, median and high value of each figure, per case and shape. Rounds
count as separate samples. Use the spread to choose the limits for each workload.
It asserts nothing.

    python3 test/memory_spread.py run1.json run2.json run3.json
"""
import argparse
import json
from pathlib import Path
import statistics


def samples(row):
    """One dict of figures per round, or one for the whole row without rounds."""
    rounds = row.get('rounds') or [dict(row, settled=row['after'], heap_peak_bytes={
        k: v['heap_peak_bytes'] for k, v in row['commands'].items()
        if isinstance(v, dict) and 'heap_peak_bytes' in v})]
    for r in rounds:
        figures = {'ops_per_s': r['ops_per_s'], 'median_us': r['median_us'], 'p99_us': r['p99_us']}
        figures.update({'heap_peak ' + k: v for k, v in r['heap_peak_bytes'].items() if k != 'hello'})
        figures.update({k: v for k, v in r['settled'].items()
                        if k in ('used_memory', 'used_memory_rss', 'rss_high_water')})
        yield figures


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('runs', nargs='+', type=Path)
    args = parser.parse_args()
    table = {}
    for path in args.runs:
        for row in json.loads(path.read_text())['results']:
            shape = (row['case'], row.get('entries', ''), row.get('value_bytes', ''))
            for figures in samples(row):
                for name, value in figures.items():
                    table.setdefault(shape, {}).setdefault(name, []).append(value)
    print('| Case | Figure | Samples | Low | Median | High |')
    print('| --- | --- | ---: | ---: | ---: | ---: |')
    for (case, entries, size), figures in table.items():
        label = ' '.join(str(x) for x in (case, entries, size) if x != '')
        for name, values in figures.items():
            print(f'| {label} | {name} | {len(values)} | {min(values):,} | '
                  f'{statistics.median(values):,} | {max(values):,} |')


if __name__ == '__main__':
    main()
