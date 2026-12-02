#!/usr/bin/env bash
# The dataset workloads: big's rows as Hive-partitioned layouts, read as lazy dataset frames.
#
#   bench/dataset.sh [passes]
#
# Run after bench/run.sh, whose inputs (target/bench/data/big.parquet) and class path it uses. bench/Datasets.java
# writes big's rows once as the Hive layouts target/bench/data/hive10 and hive100; then each pass times
# bench/Datasets.java, with the machine load before each, into target/bench/dataset-<date>.txt, summarized by
# bench/compare.py.
set -euo pipefail

PASSES=${1:-2}
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
WORK=target/bench
if [ ! -f "$WORK/data/big.parquet" ] || [ ! -f "$WORK/classpath" ]; then
  echo "run bench/run.sh first: it writes the inputs and the class path" >&2
  exit 1
fi
OUT="$WORK/dataset-$(date +%Y%m%d-%H%M%S).txt"

mvn -o -q compile
JAVA_RUN="${JAVA_HOME:?}/bin/java -cp target/classes:$(cat "$WORK/classpath") bench/Datasets.java"
$JAVA_RUN layout "$WORK/data" 2>> "$WORK/java.log"

load() { uptime | sed 's/.*load averages*: //'; }
CPU="$(sysctl -n machdep.cpu.brand_string 2>/dev/null || uname -p)"
echo "dataset, rows $(cat "$WORK/data/rows"), passes $PASSES, $(uname -m), $CPU" > "$OUT"
for pass in $(seq 1 "$PASSES"); do
  echo "== pass $pass dataset, load $(load)" >> "$OUT"
  $JAVA_RUN time "$WORK/data" --out "$OUT" 2>> "$WORK/java.log"
done
python3 bench/compare.py "$OUT"
echo "results: $OUT"
