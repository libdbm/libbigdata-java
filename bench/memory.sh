#!/usr/bin/env bash
# The memory benchmarks: each workload in its own JVM, for two builds.
#
#   bench/memory.sh <before-tree> <after-tree> [runs]
#
# Each tree is a source tree of this project (one made by `git archive <commit> | tar -x -C <dir>`), built here with
# `mvn -o -q package -DskipTests` if it has no cli jar. Run after bench/run.sh, whose inputs it uses:
# target/bench/data/big.parquet and the class path target/bench/classpath.
# bench/Memory.java is compiled against each tree into <tree>/target/memory and writes its inputs once, from big's
# rows, as target/bench/data/large8 (8 files of 2,000,000 rows) and files1000 (1,000 files of 20,000 rows).
#
# The workloads: an S3 open of a 400 MB object on a loopback server that ignores Range; a stream of large8 at
# concurrency 8; the schema pass over files1000; an eager read of bench/Datasets.java's hive10 and hive100 pruned to one
# partition (timed in process, the median of the last 5 of 7); and the cli jar's `SELECT *` of big (1,000,000
# rows) as a table, JSON and CSV, stdout to /dev/null. For each: [runs] runs (default 3) at the JVM's default heap under
# `/usr/bin/time -l`, the median peak RSS ("maximum resident set size") and the median times the workload logs (the wall
# time for the cli); then the smallest -Xmx it completes in, found by halving between 16 and 4096 MB to 8 MB under
# -XX:+ExitOnOutOfMemoryError (a run that exits non-zero, or takes over 300 s, fails). Results into
# target/bench/memory-<date>.txt.
set -euo pipefail

BEFORE="$(cd "${1:?usage: bench/memory.sh <before-tree> <after-tree> [runs]}" && pwd)"
AFTER="$(cd "${2:?usage: bench/memory.sh <before-tree> <after-tree> [runs]}" && pwd)"
RUNS=${3:-3}
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
WORK=target/bench
if [ ! -f "$WORK/data/big.parquet" ] || [ ! -f "$WORK/classpath" ]; then
  echo "run bench/run.sh first: it writes the inputs and the class path" >&2
  exit 1
fi
JAVA="${JAVA_HOME:?}/bin/java"
CLASSPATH_FILE="$ROOT/$WORK/classpath"
for tree in "$BEFORE" "$AFTER"; do
  if ! ls "$tree"/target/libbigdata-*-cli.jar > /dev/null 2>&1; then
    (cd "$tree" && mvn -o -q package -DskipTests)
  fi
  "${JAVA_HOME}/bin/javac" -d "$tree/target/memory" -cp "$tree/target/classes:$(cat "$CLASSPATH_FILE")" \
    bench/Memory.java
done
"$JAVA" -cp "$AFTER/target/memory:$AFTER/target/classes:$(cat "$CLASSPATH_FILE")" Memory layout "$WORK/data" \
  2>> "$WORK/java.log"

OUT="$ROOT/$WORK/memory-$(date +%Y%m%d-%H%M%S).txt"
load() { uptime | sed 's/.*load averages*: //'; }
echo "memory, runs $RUNS, $(uname -m), $(sysctl -n machdep.cpu.brand_string 2>/dev/null || uname -p), $("$JAVA" \
  -version 2>&1 | head -1), load $(load)" > "$OUT"
echo "before $BEFORE, after $AFTER" >> "$OUT"
python3 - "$JAVA" "$CLASSPATH_FILE" "$BEFORE" "$AFTER" "$RUNS" "$ROOT/$WORK" >> "$OUT" <<'EOF'
import glob, re, statistics, subprocess, sys, time

java, classpath, before, after, runs, work = sys.argv[1], open(sys.argv[2]).read().strip(), sys.argv[3], \
    sys.argv[4], int(sys.argv[5]), sys.argv[6]
data = f'{work}/data'
select = "SELECT * FROM 'big.parquet'"


def library(tree, workload, argument):
    return lambda heap: ([java] + heap + ['-cp', f'{tree}/target/memory:{tree}/target/classes:{classpath}',
                                          'Memory', workload, argument], work)


def cli(tree, form):
    jar = glob.glob(f'{tree}/target/libbigdata-*-cli.jar')[0]
    return lambda heap: ([java, '--sun-misc-unsafe-memory-access=allow'] + heap + ['-jar', jar, '-o', form, '-e',
                                                                                  select], data)


workloads = [
    ('S3 open, 400 MB, Range ignored', lambda tree: library(tree, 's3', '400000000')),
    ('dataset stream, 8 x 2M rows, concurrency 8', lambda tree: library(tree, 'stream', data)),
    ('dataset schema, 1,000 files', lambda tree: library(tree, 'schema', data)),
    ('dataset eager read pruned to `k = 3`, hive10 and hive100', lambda tree: library(tree, 'pruned', data)),
    ('cli `SELECT *` 1M rows, table', lambda tree: cli(tree, 'table')),
    ('cli `SELECT *` 1M rows, json', lambda tree: cli(tree, 'json')),
    ('cli `SELECT *` 1M rows, csv', lambda tree: cli(tree, 'csv')),
]


def once(command):
    arguments, directory = command
    start = time.perf_counter()
    try:
        done = subprocess.run(['/usr/bin/time', '-l'] + arguments, cwd=directory, stdout=subprocess.DEVNULL,
                              stderr=subprocess.PIPE, timeout=300)
    except subprocess.TimeoutExpired:
        return False, 0, '', 300000
    wall = (time.perf_counter() - start) * 1000
    text = done.stderr.decode(errors='replace')
    rss = int(re.search(r'(\d+)\s+maximum resident set size', text).group(1))
    line = re.search(r'memory: (.*)', text)
    return done.returncode == 0, rss, line.group(1) if line else '', wall


def least(make):
    low, high = 16, 4096
    if not once(make(['-Xmx%dm' % high, '-XX:+ExitOnOutOfMemoryError']))[0]:
        return f'over {high}'
    while high - low > 8:
        middle = (low + high) // 2
        if once(make(['-Xmx%dm' % middle, '-XX:+ExitOnOutOfMemoryError']))[0]:
            high = middle
        else:
            low = middle
    return f'{high}'


def times(line, wall):
    found = re.findall(r'([\d.]+) ms', line)
    return ', '.join(found) if found else f'{wall:.0f}'


rows = []
for label, build in workloads:
    cells = {}
    for name, tree in (('before', before), ('after', after)):
        make = build(tree)
        results = [once(make([])) for _ in range(runs)]
        if not all(ok for ok, _, _, _ in results):
            cells[name] = ('failed', 'failed', least(make), '')
            continue
        rss = statistics.median(rss for _, rss, _, _ in results) / (1 << 20)
        middle = sorted(results, key=lambda result: result[3])[len(results) // 2]
        cells[name] = (f'{rss:.0f}', times(middle[2], middle[3]), least(make), middle[2])
    rows.append((label, cells))
    print(f'{label}: before {cells["before"]}, after {cells["after"]}', file=sys.stderr, flush=True)

print('| Workload | Peak RSS before (MB) | Peak RSS after (MB) | Least -Xmx before (MB) | Least -Xmx after (MB) '
      '| Time before (ms) | Time after (ms) |')
print('|---|--:|--:|--:|--:|--:|--:|')
for label, cells in rows:
    b, a = cells['before'], cells['after']
    print(f'| {label} | {b[0]} | {a[0]} | {b[2]} | {a[2]} | {b[1]} | {a[1]} |')
print()
for label, cells in rows:
    for name in ('before', 'after'):
        if cells[name][3]:
            print(f'- {label}, {name}: {cells[name][3]}')
EOF
cat "$OUT"
echo "results: $OUT"
