#!/usr/bin/env bash
# Measure keel builds and etcd on this machine, in turns, with the same load.
#   bench/compare.sh PART DATA_DIR OUT_DIR NAME=BINARY...
# NAME is etcd for the etcd binary, and any other name for a keel-kv binary.
# PART is one of:
#   main      1 to 256 clients, writes and linearizable reads, 3 and 5 members
#   rate      1000 writes per second from 64 clients, latency from the planned time
#   large     data 8 times larger than the memory of a member: reads, writes and a
#             restart, 5 times on one cluster, because the fill writes 100 GB
#   steady    a long run with a fixed rate, with merges
#   syncs     ptrace counts the sync calls of all members (slow, only for the count)
# Example, one round of the main table on 6 cores:
#   taskset -c 0,2,4,6,8,10 bench/compare.sh main /data out keel=./keel-kv etcd=./etcd
set -euo pipefail
PART=$1 DATA=$2 OUT=$3
MEMORY=${MEMORY:-512M} # of one member, in the part "large"
shift 3
HERE=$(cd "$(dirname "$0")" && pwd)
LOAD=${LOAD:-$HERE/load/keel-load}
[ -x "$LOAD" ] || (cd "$HERE/load" && go build -o "$LOAD" .)
mkdir -p "$DATA" "$OUT"

# member NAME BINARY EXTRA... runs the load tool against one system.
member() {
  local name=$1 bin=$2
  shift 2
  local sys=keel
  [ "$name" = etcd ] && sys=etcd
  "$LOAD" -system "$sys" -bin "$bin" -label "$name" -data "$DATA" "$@"
}

# limited BINARY prints a script that runs it with at most $MEMORY, page cache
# included.
limited() {
  local f
  f=$(mktemp "$OUT/limited.XXXXXX")
  printf '#!/bin/sh\nexec systemd-run --user --scope -q -p MemoryMax=%s -p MemorySwapMax=0 %s "$@"\n' "$MEMORY" "$1" > "$f"
  chmod +x "$f"
  echo "$f"
}

for pair in "$@"; do
  name=${pair%%=*} bin=$(realpath "${pair#*=}")
  case $PART in
    main)
      member "$name" "$bin" -nodes 3 -warmup 2s -duration 8s -out "$OUT/main.jsonl"
      member "$name" "$bin" -nodes 5 -warmup 2s -duration 8s -clients 1,64,256 -out "$OUT/main.jsonl" ;;
    rate)
      member "$name" "$bin" -warmup 3s -duration 15s -clients 64 -ops put@1000 -out "$OUT/rate.jsonl" ;;
    large)
      b=$(limited "$bin")
      member "$name" "$b" -keys "${KEYS:-4000000}" -value 1024 -warmup 5s -duration 20s \
        -trace "$OUT/large-$name-trace" -clients 64 -ops "$(printf 'get,put,restart,%.0s' 1 2 3 4 5 | sed 's/,$//')" -out "$OUT/large.jsonl"
      rm "$b" ;;
    steady)
      member "$name" "$bin" -keys "${KEYS:-1000000}" -value 1024 -warmup 10s -duration "${SECONDS_LONG:-300}s" \
        -clients 256 -ops "put@${RATE:-3000}" -out "$OUT/steady.jsonl" ;;
    syncs)
      member "$name" "$bin" -count-syncs -keys 1000 -warmup 2s -duration 5s -clients 1,64 -ops put -out "$OUT/syncs.jsonl" ;;
    *) echo "unknown part $PART" >&2; exit 2 ;;
  esac
done
