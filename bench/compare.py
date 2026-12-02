"""Summarize a bench/run.sh, bench/dataset.sh or bench/s3.sh results file: one row per workload, its time in each pass
and the best of them, and whether every pass gave the same answer; for bench/s3.sh, first the requests each workload
took, as the counting proxy saw them. Given a second, earlier results file, each workload's best time is compared with
its best there (this run / that run).

    python3 bench/compare.py target/bench/results-<date>.txt [target/bench/results-<earlier>.txt]

Numbers compare as numbers within a relative 1e-9; any other difference between passes is listed below the table.
"""

import re
import statistics
import sys

SECTION = re.compile(r'^== pass (\d+) (sql|spill|dataset|s3), load (.*)$')
LINE = re.compile(r'^\s*([0-9.]+) ms  (.*?)  \| (.*)$')
COUNT = re.compile(r'^count: (.*?)  (.*?)  \| (.*)$')


def same(left, right):
    """Whether two answers agree: `[a,b]` rows element by element, numbers within a relative 1e-9."""
    if left == right:
        return True
    if not (left.startswith('[') and right.startswith('[')):
        return False
    first, second = left[1:-1].split(','), right[1:-1].split(',')
    if len(first) != len(second):
        return False
    for one, two in zip(first, second):
        one, two = one.strip(), two.strip()
        if one == two:
            continue
        try:
            x, y = float(one), float(two)
        except ValueError:
            return False
        if abs(x - y) > 1e-9 * max(abs(x), abs(y)):
            return False
    return True


def read(path):
    """The file's header, loads, request counts and, per workload in order, its times and answers by pass."""
    times, answers, order, loads, counts = {}, {}, [], [], []
    header, section = None, None
    for line in open(path):
        line = line.rstrip('\n')
        match = COUNT.match(line)
        if match:
            counts.append((match[3], match[1], match[2]))
            continue
        match = SECTION.match(line)
        if match:
            section = (int(match[1]), match[2])
            loads.append('pass %d %s: %s' % (section + (match[3],)))
            continue
        match = LINE.match(line)
        if not match or section is None:
            header = header or line
            continue
        npass, kind = section
        work = ('spilled: ' if kind == 'spill' else '') + match[3]
        if work not in times:
            order.append(work)
            times[work], answers[work] = {}, {}
        times[work][npass] = float(match[1])
        answers[work][npass] = match[2]
    return header, loads, counts, order, times, answers


def main(path, baseline):
    header, loads, counts, order, times, answers = read(path)
    before = read(baseline)[4] if baseline else None
    passes = sorted({npass for work in order for npass in times[work]})
    print(header)
    print()
    if counts:
        print('| Workload | Requests | Answer |')
        print('|---|---|---|')
        for work, text, answer in counts:
            total = sum(int(part.rpartition('=')[2]) for part in text.split(', ') if part)
            print('| `%s` | %d (%s) | %s |' % (work, total, text, answer))
        print()
    for load in loads:
        print('- ' + load)
    print()
    columns = ['pass %d' % npass for npass in passes] + ['best'] + (['/ before'] if before else [])
    print('| Workload | ' + ' | '.join(columns) + ' | Answers |')
    print('|---|' + '--:|' * len(columns) + '---|')
    differ, ratios = [], []
    for work in order:
        cells = ['-' if times[work].get(npass) is None else '%.1f' % times[work][npass] for npass in passes]
        best = min(times[work].values())
        cells.append('%.1f' % best)
        if before:
            earlier = before.get(work)
            if earlier:
                ratios.append(best / min(earlier.values()))
                cells.append('%.2f' % ratios[-1])
            else:
                cells.append('-')
        found = answers[work]
        first = next(iter(found.values()))
        agree = all(same(first, answer) for answer in found.values())
        if not agree:
            differ.append((work, found))
        print('| `%s` | %s | %s |' % (work.replace('|', '\\|'), ' | '.join(cells), 'agree' if agree else 'DIFFER'))
    print()
    summary = 'Workloads: %d; answers differ between passes on %d.' % (len(order), len(differ))
    if ratios:
        summary += ' Against the earlier run: median %.2f, %d over 1.10, %d under 0.90.' % (
            statistics.median(ratios), sum(r > 1.10 for r in ratios), sum(r < 0.90 for r in ratios))
    print(summary)
    for work, found in differ:
        print()
        print('Differs: ' + work)
        for npass, answer in sorted(found.items()):
            print('  pass %d: %s' % (npass, answer))


if __name__ == '__main__':
    if len(sys.argv) not in (2, 3):
        sys.exit('usage: compare.py <results> [<earlier results>]')
    main(sys.argv[1], sys.argv[2] if len(sys.argv) == 3 else None)
