#!/usr/bin/env bash
# The s3 workloads against one throwaway SeaweedFS container.
#
#   bench/s3.sh [passes]
#
# Run after bench/run.sh, whose inputs (target/bench/data/big.parquet) and class path it uses; bench/Datasets.java
# writes the Hive layouts when they are absent. The store is the test resource
# src/test/resources/com/libdbm/bigdata/storage/s3/stores.json's first (its image, port, throwaway keys and identity
# file), started as the container libbigdata-java-bench, labelled libbigdata-java-bench, on a port of 127.0.0.1 docker
# chooses, and removed when the script ends, on failure too. It never reaches any other store.
#
# bench/S3.java setup writes the inputs; then the workloads run once through bench/s3proxy.py, which counts every
# request on the way to the store, and each pass times bench/S3.java straight against the store, with the machine load
# before each, into target/bench/s3-<date>.txt, summarized by bench/compare.py.
set -euo pipefail

PASSES=${1:-2}
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
WORK=target/bench
if [ ! -f "$WORK/data/big.parquet" ] || [ ! -f "$WORK/classpath" ]; then
  echo "run bench/run.sh first: it writes the inputs and the class path" >&2
  exit 1
fi
NAME=libbigdata-java-bench
BUCKET=libbigdata-bench
OUT="$WORK/s3-$(date +%Y%m%d-%H%M%S).txt"
TEMP="$(mktemp -d)"
PROXY=

cleanup() {
  [ -n "$PROXY" ] && kill "$PROXY" 2> /dev/null || true
  docker rm -f "$NAME" > /dev/null 2>&1 || true
  rm -rf "$TEMP"
}
trap cleanup EXIT INT TERM

# The first store of the resource: image, port, keys and arguments, its files written to $TEMP.
python3 - "$TEMP" > "$TEMP/store" <<'EOF'
import json, os, sys
config = json.load(open('src/test/resources/com/libdbm/bigdata/storage/s3/stores.json'))
store = config['stores'][0]
mounts = []
for path, content in store['files'].items():
    local = os.path.join(sys.argv[1], os.path.basename(path))
    json.dump(content, open(local, 'w'))
    mounts += ['-v', '%s:%s:ro' % (local, path)]
print(store['image'])
print(store['port'])
print(store['access'])
print(store['secret'])
print(' '.join(mounts))
print(' '.join(store['args']))
EOF
{ read -r IMAGE; read -r PORT; read -r S3_ACCESS; read -r S3_SECRET; read -r MOUNTS; read -r ARGS; } < "$TEMP/store"
export S3_ACCESS S3_SECRET

# shellcheck disable=SC2086
docker run -d --rm --name "$NAME" --label "$NAME=$$" -p "127.0.0.1::$PORT" $MOUNTS "$IMAGE" $ARGS > /dev/null
ADDRESS=
for _ in $(seq 1 100); do
  ADDRESS="$(docker port "$NAME" "$PORT" 2> /dev/null | head -1)" && [ -n "$ADDRESS" ] && break
  sleep 0.5
done
ENDPOINT="http://$ADDRESS"

python3 bench/s3proxy.py "$TEMP/proxy" "$ADDRESS" &
PROXY=$!
for _ in $(seq 1 100); do
  [ -s "$TEMP/proxy" ] && break
  sleep 0.1
done
COUNTED="http://127.0.0.1:$(cat "$TEMP/proxy")"

mvn -o -q compile
JAVA_RUN="${JAVA_HOME:?}/bin/java -cp target/classes:$(cat "$WORK/classpath")"
if [ ! -d "$WORK/data/hive10" ]; then
  $JAVA_RUN bench/Datasets.java layout "$WORK/data" 2>> "$WORK/java.log"
fi
$JAVA_RUN bench/S3.java setup "$ENDPOINT" "$BUCKET" "$WORK/data" 2>> "$WORK/java.log"

load() { uptime | sed 's/.*load averages*: //'; }
CPU="$(sysctl -n machdep.cpu.brand_string 2>/dev/null || uname -p)"
echo "s3, $IMAGE, passes $PASSES, $(uname -m), $CPU" > "$OUT"
echo "== counts, through the proxy" >> "$OUT"
$JAVA_RUN bench/S3.java count "$COUNTED" "$BUCKET" --counts "$COUNTED/__counts" --out "$OUT" 2>> "$WORK/java.log"
for pass in $(seq 1 "$PASSES"); do
  echo "== pass $pass s3, load $(load)" >> "$OUT"
  $JAVA_RUN bench/S3.java time "$ENDPOINT" "$BUCKET" --out "$OUT" 2>> "$WORK/java.log"
done
python3 bench/compare.py "$OUT"
echo "results: $OUT"
# The reads again, each first run 200 times untimed, so the JIT has compiled them.
WARM="${OUT%.txt}-warm.txt"
echo "s3 reads, warmed, $IMAGE, $(uname -m), $CPU" > "$WARM"
echo "== pass 1 s3, load $(load)" >> "$WARM"
$JAVA_RUN bench/S3.java time "$ENDPOINT" "$BUCKET" --warm 200 --out "$WARM" 2>> "$WORK/java.log"
python3 bench/compare.py "$WARM"
echo "results: $WARM"
