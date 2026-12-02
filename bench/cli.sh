#!/usr/bin/env bash
# The CLI as a process: the wall time of each run, the median of [runs] after two untimed runs, `java -jar` plain and
# with a JDK 25 AOT cache interleaved per workload.
#
#   bench/cli.sh [runs]
#
# Environment: JAVA_HOME (required, JDK 25). Run after bench/run.sh, whose inputs it uses. The cli jar is built if
# missing. The inputs go to target/bench/cli/ once: big.parquet (bench/Data.java's 1,000,000 rows), big.csv (its rows
# as CSV, written by the jar) and the REPL session bench/cli.sql (20 statements). The AOT cache is trained once on the
# session (-XX:AOTCacheOutput, then -XX:AOTCache). Each workload's stdout is compared across the runners once. Results
# into target/bench/cli-<date>.txt.
set -euo pipefail

RUNS=${1:-10}
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
if [ ! -f target/bench/data/big.parquet ]; then
  echo "run bench/run.sh first: it writes the inputs" >&2
  exit 1
fi
WORK=target/bench/cli
mkdir -p "$WORK"
JAR="$(ls target/libbigdata-*-cli.jar 2>/dev/null | head -1 || true)"
if [ -z "$JAR" ]; then
  mvn -o -q package -DskipTests
  JAR="$(ls target/libbigdata-*-cli.jar | head -1)"
fi
JAR="$ROOT/$JAR"
JAVA="${JAVA_HOME:?}/bin/java"
FLAG=--sun-misc-unsafe-memory-access=allow
OUT="$ROOT/target/bench/cli-$(date +%Y%m%d-%H%M%S).txt"

cp bench/cli.sql "$WORK/session.sql"
cd "$WORK"
[ -f big.parquet ] || cp "$ROOT/target/bench/data/big.parquet" .
[ -f big.csv ] || "$JAVA" $FLAG -jar "$JAR" -o csv -e "SELECT * FROM 'big.parquet'" > big.csv
if [ ! -f cli.aot ] || [ "$JAR" -nt cli.aot ]; then
  rm -f cli.aot
  "$JAVA" $FLAG -XX:AOTCacheOutput=cli.aot -jar "$JAR" < session.sql > /dev/null 2> aot.log
fi

load() { uptime | sed 's/.*load averages*: //'; }
echo "cli, runs $RUNS, $(uname -m), $(sysctl -n machdep.cpu.brand_string 2>/dev/null || uname -p), $("$JAVA" \
  -version 2>&1 | head -1), load $(load)" > "$OUT"
python3 - "$JAVA" "$JAR" "$RUNS" >> "$OUT" <<'PYTHON'
import re, statistics, subprocess, sys, time

java, jar, runs = sys.argv[1], sys.argv[2], int(sys.argv[3])
big = "'big.parquet'"
group = f"SELECT g, COUNT(*) AS n, AVG(v) AS a FROM {big} GROUP BY g ORDER BY n DESC, g LIMIT 5"
workloads = [
    ('--version', ['--version'], None),
    ('-e "SELECT 1"', ['-e', 'SELECT 1'], None),
    ('COUNT(*) big', ['-e', f'SELECT COUNT(*) AS n FROM {big}'], None),
    ('AVG, MAX big', ['-e', f'SELECT AVG(v) AS a, MAX(h) AS m FROM {big}'], None),
    ('GROUP BY big', ['-e', group], None),
    ('-c big.csv, COUNT, AVG', ['-c', 'b:big.csv', '-e', 'SELECT COUNT(*) AS n, AVG(v) AS a FROM b'], None),
    ('SELECT * 1M rows, table', ['-e', f'SELECT * FROM {big}'], None),
    ('SELECT * 1M rows, json', ['-o', 'json', '-e', f'SELECT * FROM {big}'], None),
    ('SELECT * 1M rows, csv', ['-o', 'csv', '-e', f'SELECT * FROM {big}'], None),
    ('REPL, 20 statements', [], 'session.sql'),
]
flag = '--sun-misc-unsafe-memory-access=allow'
runners = [('java -jar', [java, flag, '-jar', jar]),
           ('java -jar, AOT cache', [java, flag, '-XX:AOTCache=cli.aot', '-jar', jar])]


def once(command, stdin):
    with open(stdin or '/dev/null', 'rb') as source:
        start = time.perf_counter()
        subprocess.run(command, stdin=source, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, check=True)
        return time.perf_counter() - start


def answer(command, stdin):
    with open(stdin or '/dev/null', 'rb') as source:
        return subprocess.run(command, stdin=source, capture_output=True, check=True).stdout.decode()


print('| Workload | ' + ' | '.join(name for name, _ in runners) + ' | AOT cache / plain | Answers |')
print('|---|' + '--:|' * (len(runners) + 1) + '---|')
for label, arguments, stdin in workloads:
    for _, base in runners:
        for _ in range(2):
            once(base + arguments, stdin)
    times = {name: [] for name, _ in runners}
    for _ in range(runs):
        for name, base in runners:
            times[name].append(once(base + arguments, stdin))
    medians = [statistics.median(times[name]) * 1000 for name, _ in runners]
    answers = {answer(base + arguments, stdin) for _, base in runners}
    cells = ' | '.join(f'{value:.0f}' for value in medians)
    print(f'| `{label}` | {cells} | {medians[1] / medians[0]:.2f} | {"agree" if len(answers) == 1 else "DIFFER"} |',
          flush=True)
PYTHON
cat "$OUT"
echo "results: $OUT"
