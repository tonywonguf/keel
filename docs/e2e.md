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

On GitHub the same test runs on a hosted runner with 4 CPUs, with Docker in
place of podman ([.github/workflows/e2e.yml](../.github/workflows/e2e.yml)).
Each pull request gets a short run. The results are an artifact of the run:

```sh
gh workflow run e2e.yml --ref BRANCH -f kills=100 -f partitions=20
gh run download RUN-ID
```

On one machine with Go and kind, `test/e2e/build.sh` without a host only builds,
and `KIND_EXPERIMENTAL_PROVIDER=docker test/e2e/run.sh` runs.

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
   the members of the leader are exactly the 5 pods, all with a vote, and 5
   PVCs exist; then back to 3. Then the same a second time: the pods come back
   with the same names and need new raft ids. The time is from the patch until
   the members and the KVCluster status are right. Removed pods may still be
   terminating.
3. **kills**: force-delete the leader pod (`gracePeriodSeconds: 0`, the same
   request as `kubectl delete pod --grace-period=0 --force`). Note: the
   kubelet still stops the container with SIGTERM first, and keel-kv hands
   off leadership on SIGTERM. So this phase mostly measures a graceful
   hand-off, not a crash.
4. **crashes**: call `POST /admin/crash` on the leader. keel-kv exits at once
   (`os.Exit`), with no hand-off, like a SIGKILL. The machine still answers
   and refuses connections, and that is the sign for the followers. After the
   measurement the driver force-deletes the crashed pod, so that the next round
   does not wait for a CrashLoopBackOff delay. Kubernetes starts the new pod
   while the old container can still run. This tests the lock on the data
   directory too.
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

## Slow rounds in the 2026-12-10 runs

`crashes.csv` has the term of the old leader for each round. Nothing else
starts an election between two crash rounds, so the difference to the next
round's `old_term` is the number of terms that one failover used.

**Failover above 2 s.** In the 100-round run, 97 failovers used one term and
2 used two (rounds 44 and 53; round 100 has no next round). Those two are the
only rounds above 2 s (2.95 s and 3.11 s). So each needed a second election,
which adds about one election timeout. The run did not keep the raft logs of
those terms, so it cannot say why the first election ended without a leader
(a split vote and delayed vote messages both fit).

The in-process bench (`cmd/failover-bench -raft-log`) keeps those logs. With
the default 100 ms tick, 1 of 200 kills used two terms and took 2.9 s, the
other 199 took at most 1.9 s. In that round both followers started an election
within 4 ms, each voted for itself, and neither got a second vote. With a 10 ms
tick, every one of the 32 failed terms in 720 kills was a split vote of the same
kind. So a split vote is the likely cause of the two kind rounds, but their own
logs are gone.

**The 44.8 s recovery** (round 75) is `kill_to_healthy`, not failover: the
first write was acknowledged after 1.5 s, and the longest gap between
acknowledged writes was 1.5 s. The time went into getting the third member
ready again. The operator logged no action or error in that window. The run
kept no pod events, kubelet logs or logs of replaced containers, so the data
does not show the cause. The 20-round Terraform run has one round of the same
kind (round 7, 54.8 s).
