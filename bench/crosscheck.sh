#!/usr/bin/env bash
# Is bench/load fair to etcd? This script measures etcd with the benchmark tool
# of etcd and with bench/load, and then etcd with larger limits for its batches.
# All of them: 3 members, 256 clients, 64 connections, 256-byte values, 100,000 keys.
#
#   bench/crosscheck.sh DATA OUT ETCD BENCHMARK
#
# BENCHMARK is the tool from the etcd repository:
#   go build -o benchmark ./tools/benchmark
set -euo pipefail
DATA=$1 OUT=$2 ETCD=$3 TOOL=$4
HERE=$(cd "$(dirname "$0")" && pwd)
LOAD=${LOAD:-$HERE/load/keel-load}
mkdir -p "$DATA" "$OUT"

dir=$(mktemp -d "$DATA/crosscheck.XXXX")
pids=()
trap 'kill "${pids[@]}" 2>/dev/null || true; wait; rm -rf "$dir"' EXIT
peers=m0=http://127.0.0.1:23001,m1=http://127.0.0.1:23011,m2=http://127.0.0.1:23021
clients=127.0.0.1:23000,127.0.0.1:23010,127.0.0.1:23020
for i in 0 1 2; do
  "$ETCD" --name "m$i" --data-dir "$dir/m$i" --log-level error \
    --listen-client-urls "http://127.0.0.1:230${i}0" --advertise-client-urls "http://127.0.0.1:230${i}0" \
    --listen-peer-urls "http://127.0.0.1:230${i}1" --initial-advertise-peer-urls "http://127.0.0.1:230${i}1" \
    --initial-cluster "$peers" --initial-cluster-state new --quota-backend-bytes 8589934592 2> "$dir/m$i.log" &
  pids+=($!)
done
tool() { "$TOOL" --endpoints="$clients" --conns=64 --clients=256 "$@"; }
until tool put --total=256 > /dev/null 2>&1; do sleep 1; done

put=(put --key-size=11 --val-size=256 --key-space-size=100000)
tool "${put[@]}" --sequential-keys --total=100000 > /dev/null # each key one time
{
  echo "== $(date -u +%FT%TZ) benchmark tool of etcd, put"
  tool "${put[@]}" --total=200000 | grep -E 'Requests/sec|(50|99)% in|Error' || true
  echo "== $(date -u +%FT%TZ) benchmark tool of etcd, range --consistency=l"
  tool range key --total=400000 | grep -E 'Requests/sec|(50|99)% in|Error' || true
} | tee -a "$OUT/crosscheck.txt"
kill "${pids[@]}"
wait || true
pids=()

"$LOAD" -system etcd -bin "$ETCD" -label etcd -data "$DATA" -clients 256 -ops put,get -out "$OUT/crosscheck.jsonl"
"$LOAD" -system etcd -bin "$ETCD" -label etcd-tuned -data "$DATA" -clients 256 -ops put,get -out "$OUT/crosscheck.jsonl" \
  -args "--snapshot-count=100000 --backend-batch-limit=50000 --backend-batch-interval=500ms"
