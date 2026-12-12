#!/usr/bin/env bash
# Build static binaries for the end-to-end test on a machine with Go and copy
# the files that run.sh needs to the kind host.
#   test/e2e/build.sh [ssh-host] [remote-dir]
# HOST is the ssh name of the kind host. Default dir: keel-e2e/src (under the remote home).
set -euo pipefail
cd "$(dirname "$0")/../.."
HOST=${1:?usage: test/e2e/build.sh HOST}
DIR=${2:-keel-e2e/src}
STAGE=test/e2e/.stage
mkdir -p "$STAGE"
for cmd in keel-kv keel-operator keel-e2e; do
  CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -trimpath -ldflags="-s -w" -o "$STAGE/$cmd" "./cmd/$cmd"
done
# tar over ssh, so the build machine needs no rsync. Old results stay.
# deploy/ is not removed: deploy/terraform on the host holds the Terraform
# state, the provider cache and the kubeconfig of a running cluster.
ssh "$HOST" "mkdir -p $DIR && rm -rf $DIR/config $DIR/test"
tar -cf - config test deploy | ssh "$HOST" "tar -xf - -C $DIR"
echo "built and copied to $HOST:$DIR"
