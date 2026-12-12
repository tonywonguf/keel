# End-to-end test on kind

The end-to-end test runs the operator and a 3-member KVCluster in a kind
cluster (one control plane, three workers) and drives faults from a pod in
the same cluster. The results of each run are in `bench/results/`.

## How to run it

On a machine with Go:

```sh
test/e2e/build.sh HOST          # static binaries, then copy config/, test/, deploy/
```

On the kind host (rootless podman works; Docker should work too):

```sh
cd keel-e2e/src
test/e2e/run.sh                                      # all phases
DRIVER_ARGS="--kills=100 --partitions=20" test/e2e/run.sh
DELETE_CLUSTER=1 test/e2e/run.sh                     # delete the kind cluster at the end
```

`run.sh` creates the kind cluster if it does not exist, builds the images
with podman from the static binaries (`test/e2e/images.sh`), loads them with
`kind load image-archive`, installs the operator (`test/e2e/operator`, which
adds `--kv-extra-args=--allow-crash`), creates the KVCluster, and starts the
driver pod. When the driver ends, `run.sh` copies `/results` out of the pod
with `kubectl cp`, together with the operator log, the keel-kv logs and the
host and cluster versions (`env.txt`).

A saved history can be checked again on any machine with Go:

```sh
go run ./cmd/keel-e2e --check-history bench/results/<run>/kills-history.jsonl.gz
go run ./cmd/keel-e2e --check-history <file> --corrupt   # must report Illegal
```

## What the driver does

The driver (`cmd/keel-e2e`, logic in `internal/e2e`) talks to the client
Service `kv.keel-e2e.svc:8080` like a user, and to each pod IP for `/status`
and the fault injector. It runs these phases in order:

1. **basic**: wait until the KVCluster is Running with 3 ready members; 20
   puts and reads and one compare-and-swap through the Service.
2. **scale**: set `spec.replicas` to 5 and wait until 5 members are healthy,
   the leader reports members 1 to 5 and 5 PVCs exist; then back to 3
   (members 1 to 3, 3 PVCs). The time is from the patch until the members and
   the KVCluster status are right. Removed pods may still be terminating.
3. **kills**: force-delete the leader pod (`gracePeriodSeconds: 0`, the same
   request as `kubectl delete pod --grace-period=0 --force`). Note: the
   kubelet still stops the container with SIGTERM first, and keel-kv hands
   off leadership on SIGTERM. So this phase mostly measures a graceful
   hand-off, not a crash.
4. **crashes**: call `POST /admin/crash` on the leader. keel-kv exits at once
   (`os.Exit`), with no hand-off, like a SIGKILL. The followers must detect
   the loss with the election timeout. After the measurement the driver
   force-deletes the crashed pod, so that the next round does not wait for a
   CrashLoopBackOff delay.
5. **partitions**: call `POST /admin/partition` on the leader with all other
   member ids. The leader then drops all raft traffic to and from them. The
   driver waits for a new leader, checks that the isolated leader steps down
   (CheckQuorum), holds the partition for 6 s, heals it, and waits until all
   members are healthy again.
6. **upgrade**: change `spec.image` from `localhost/keel-kv:e2e` to
   `localhost/keel-kv:e2e-v2` (the same binary with a different image id).
   The operator restarts the followers one at a time, moves leadership, and
   restarts the old leader last.

Before each fault the driver waits until all members are ready and agree on
one leader, the leader reports exactly the expected members, and the
KVCluster is Running. Then it waits 2 s more.

### Load and measurements

During kills, crashes, partitions and upgrade, two loads run through the
client Service, with no keep-alive connections (so each request picks a pod
again):

- **Prober**: every 20 ms it starts a put of a new key in its own goroutine
  (3 s timeout, up to 1024 in flight). A slow or stuck request does not delay
  the next probe. Each probe records its call time, return time and result.
- **Workload**: 6 clients do get (40 percent), put (30 percent) and
  compare-and-swap (30 percent) on 24 keys, with a 5 ms pause, and record a
  history for porcupine. A write with a timeout or an unknown error is
  recorded as "may take effect at any time after the call". A write refused
  with a connection error, or answered with 503 `"applied":false`, is not
  recorded (it did not happen). A failed read is not recorded.

For one kill or crash at time `t_kill`:

- `kill_to_dead`: the old leader pod IP stops answering `/healthz`
  (`t_dead`; polled every 5 ms).
- `kill_to_leader`: a surviving member says that it leads in a newer term
  (polled every 10 ms on the pod IPs).
- `kill_to_ack`: the first acknowledged probe that was **sent after
  `t_dead`**, measured to its acknowledgement. This is the failover number.
  Probes sent before `t_dead` do not count, because the old leader may still
  have answered them.
- `longest_ack_gap`: the longest time between two probe acknowledgements
  from 1 s before the kill until the cluster is healthy again.
- `kill_to_healthy`: all members ready again (the replacement pod included).

For a partition, the times count from the partition call: new leader, step
down of the isolated leader, first acknowledged probe sent after the
partition.

At the end of each phase:

- Every acknowledged probe key is read back with a linearizable GET (up to
  20 tries per key on errors). A missing key or a wrong value is a lost
  acknowledged write.
- porcupine checks the workload history (per key, 10 minute limit).

Percentiles use the nearest rank. With 100 samples, p99 is the second
largest value.
