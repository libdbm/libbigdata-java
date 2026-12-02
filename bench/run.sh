#!/usr/bin/env bash
# The common benchmark: the SQL workloads of bench/queries.sql over in-memory tables, and the spilled ones of
# bench/spill.sql under a 4,096-byte spill threshold.
#
#   bench/run.sh [rows] [passes]
#
# Environment: JAVA_HOME (required, JDK 25). bench/Data.java writes the inputs to target/bench/data/ once per row
# count. Each pass runs the SQL and the spilled workloads, with the machine load before each, into
# target/bench/results-<date>.txt, summarized by bench/compare.py.
set -euo pipefail

ROWS=${1:-1000000}
PASSES=${2:-2}
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
WORK=target/bench
mkdir -p "$WORK/data"
OUT="$WORK/results-$(date +%Y%m%d-%H%M%S).txt"

mvn -o -q compile
mvn -o -q dependency:build-classpath -Dmdep.outputFile="$WORK/classpath" > /dev/null
JAVA="${JAVA_HOME:?}/bin/java -cp target/classes:$(cat "$WORK/classpath")"
if [ ! -f "$WORK/data/big.parquet" ] || [ "$(cat "$WORK/data/rows" 2>/dev/null)" != "$ROWS" ]; then
  $JAVA bench/Data.java "$ROWS" "$WORK/data" 2>> "$WORK/java.log"
  echo "$ROWS" > "$WORK/data/rows"
fi

load() { uptime | sed 's/.*load averages*: //'; }
echo "rows $ROWS, passes $PASSES, $(uname -m), $(sysctl -n machdep.cpu.brand_string 2>/dev/null || uname -p)" > "$OUT"
for pass in $(seq 1 "$PASSES"); do
  echo "== pass $pass sql, load $(load)" >> "$OUT"
  $JAVA bench/Bench.java "$WORK/data" bench/queries.sql --out "$OUT" 2>> "$WORK/java.log"
  echo "== pass $pass spill, load $(load)" >> "$OUT"
  $JAVA bench/Bench.java "$WORK/data" bench/spill.sql --spill 4096 --reps 7 --out "$OUT" 2>> "$WORK/java.log"
done
python3 bench/compare.py "$OUT"
echo "results: $OUT"
