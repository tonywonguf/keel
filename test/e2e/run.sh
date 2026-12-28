#!/usr/bin/env bash
# End-to-end test of keel on kind. Run it on the kind host from the folder
# that build.sh fills (it holds config/, test/ and test/e2e/.stage/).
#   test/e2e/run.sh                       all phases, 50 kills, 10 partitions
#   DRIVER_ARGS="--phases=basic --kills=2" test/e2e/run.sh
#   DELETE_CLUSTER=1 test/e2e/run.sh      delete the kind cluster at the end
# The results go to $OUT (default results/<UTC time>).
set -euo pipefail
cd "$(dirname "$0")/../.."
export PATH="$HOME/.local/bin:$PATH"
export KIND_EXPERIMENTAL_PROVIDER=${KIND_EXPERIMENTAL_PROVIDER:-podman}
CLUSTER=${CLUSTER:-keel-e2e}
CTX="kind-$CLUSTER"
OUT=${OUT:-results/$(date -u +%Y%m%dT%H%M%SZ)}
STAGE=test/e2e/.stage
DRIVER_ARGS=${DRIVER_ARGS:-}
K="kubectl --context $CTX"
mkdir -p "$OUT"
log() { echo "$(date -u +%H:%M:%S) $*"; }

if ! kind get clusters 2>/dev/null | grep -qx "$CLUSTER"; then
  log "creating kind cluster $CLUSTER"
  CONTAINERS_CONF_OVERRIDE=$PWD/test/e2e/kind-containers.conf \
    kind create cluster --name "$CLUSTER" --config test/e2e/kind.yaml --wait 180s
fi

log "building and loading images"
test/e2e/images.sh "$CLUSTER"

log "fresh namespace and operator"
$K delete namespace keel-e2e --ignore-not-found --wait=true --timeout=180s
$K apply -k test/e2e/operator >/dev/null
$K wait --for=condition=Established crd/kvclusters.keel.tonywonguf.dev --timeout=60s >/dev/null
$K -n keel-system rollout restart deployment/keel-operator >/dev/null
$K -n keel-system rollout status deployment/keel-operator --timeout=180s
$K apply -f test/e2e/manifests/namespace.yaml -f test/e2e/manifests/driver-rbac.yaml -f test/e2e/manifests/kvcluster.yaml >/dev/null

log "starting the driver: $DRIVER_ARGS"
sed "s|value: \"--upgrade-image=localhost/keel-kv:e2e-v2\"|value: \"--upgrade-image=localhost/keel-kv:e2e-v2 $DRIVER_ARGS\"|" \
  test/e2e/manifests/driver-pod.yaml | $K apply -f - >/dev/null
$K -n keel-e2e wait --for=condition=Ready pod/keel-e2e-driver --timeout=180s >/dev/null
# No "kubectl logs -f": the kubelet follows logs with inotify, and rootless
# kind nodes share the small inotify instance limit of one host user.
LINES_SHOWN=0
show_new_lines() {
  $K -n keel-e2e logs keel-e2e-driver > "$OUT/driver-stdout.log" 2>/dev/null || true
  tail -n "+$((LINES_SHOWN + 1))" "$OUT/driver-stdout.log"
  LINES_SHOWN=$(wc -l < "$OUT/driver-stdout.log")
}
until $K -n keel-e2e exec keel-e2e-driver -- test -f /results/exit 2>/dev/null; do
  sleep 15
  show_new_lines
  PHASE=$($K -n keel-e2e get pod keel-e2e-driver -o 'jsonpath={.status.phase}' 2>&1 || true)
  if [ "$PHASE" = Failed ] || [[ "$PHASE" = *NotFound* ]]; then
    log "the driver pod is gone: $PHASE"
    $K -n keel-e2e describe pods || true
    exit 1
  fi
done
show_new_lines
EXIT=$($K -n keel-e2e exec keel-e2e-driver -- cat /results/exit)
log "driver exit code $EXIT; collecting results in $OUT"
$K -n keel-e2e cp keel-e2e-driver:/results "$OUT/raw" >/dev/null
$K -n keel-e2e logs keel-e2e-driver > "$OUT/driver-stdout.log" 2>&1 || true
$K -n keel-system logs deployment/keel-operator > "$OUT/operator.log" 2>&1 || true
for p in $($K -n keel-e2e get pods -l app.kubernetes.io/name=keel-kv -o name); do
  $K -n keel-e2e logs "$p" -c kv > "$OUT/$(basename "$p").log" 2>&1 || true
done
$K -n keel-e2e get kvcluster kv -o yaml > "$OUT/kvcluster.yaml"
{
  echo "date_utc: $(date -u +%Y-%m-%dT%H:%M:%SZ)"
  echo "host_cpu: $(lscpu | sed -n 's/^Model name: *//p')"
  echo "host_nproc: $(nproc)"
  echo "host_kernel: $(uname -r)"
  echo "host_mem: $(free -g | awk '/^Mem:/{print $2" GiB total"}')"
  echo "podman: $(podman version --format '{{.Client.Version}}')"
  echo "kind: $(kind version)"
  echo "kubectl: $(kubectl version --client 2>/dev/null | head -1)"
  echo "nodes:"
  $K get nodes -o custom-columns=NAME:.metadata.name,VERSION:.status.nodeInfo.kubeletVersion,RUNTIME:.status.nodeInfo.containerRuntimeVersion --no-headers | sed 's/^/  /'
  echo "driver_args: $DRIVER_ARGS"
  echo "driver_exit: $EXIT"
} > "$OUT/env.txt"
$K -n keel-e2e delete pod keel-e2e-driver --wait=false >/dev/null
if [ "${DELETE_CLUSTER:-0}" = 1 ]; then
  kind delete cluster --name "$CLUSTER"
fi
log "done: $OUT"
exit "$EXIT"
