#!/usr/bin/env bash
# Build the keel images from the static binaries in test/e2e/.stage (see
# build.sh) with podman and load them into a kind cluster.
#   test/e2e/images.sh [cluster]       default cluster: keel-e2e
set -euo pipefail
cd "$(dirname "$0")/../.."
export PATH="$HOME/.local/bin:$PATH"
export KIND_EXPERIMENTAL_PROVIDER=${KIND_EXPERIMENTAL_PROVIDER:-podman}
CLUSTER=${1:-keel-e2e}
STAGE=test/e2e/.stage
TOOLS=docker.io/library/busybox:1.37-musl
TMP=$(mktemp -d)
trap 'rm -rf "$TMP"' EXIT
podman build -q -t localhost/keel-kv:e2e -f test/e2e/Containerfile.kv "$STAGE" >/dev/null
# v2 is the same binary with a different image id, for the rolling upgrade.
podman build -q --label keel.e2e.version=v2 -t localhost/keel-kv:e2e-v2 -f test/e2e/Containerfile.kv "$STAGE" >/dev/null
podman build -q -t localhost/keel-operator:e2e -f test/e2e/Containerfile.operator "$STAGE" >/dev/null
podman build -q -t localhost/keel-e2e:e2e -f test/e2e/Containerfile.driver "$STAGE" >/dev/null
podman image exists "$TOOLS" || podman pull -q "$TOOLS" >/dev/null
for img in localhost/keel-kv:e2e localhost/keel-kv:e2e-v2 localhost/keel-operator:e2e localhost/keel-e2e:e2e "$TOOLS"; do
  f="$TMP/$(echo "$img" | tr '/:' '__').tar"
  podman save -q -o "$f" "$img"
  kind load image-archive "$f" --name "$CLUSTER" >/dev/null
done
echo "images loaded into kind cluster $CLUSTER"
