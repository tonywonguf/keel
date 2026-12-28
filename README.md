# keel

keel is a replicated key-value store and a Kubernetes operator that runs it.

- **keel-kv** is the store. It uses the raft library of etcd
  ([etcd-io/raft](https://github.com/etcd-io/raft) v3.7.0), with its own
  write-ahead log, snapshots and an HTTP API.
- **keel-operator** manages a `KVCluster` custom resource. It creates a
  StatefulSet, Services and a PodDisruptionBudget, changes the raft
  membership one member at a time when you scale, and does a rolling upgrade
  that moves leadership away from a pod before it restarts it.

This README gives only numbers that a test measured. Each number names its
file. The [known limits](#known-limits) section says what is not tested.

## Results

### Kubernetes (kind), 2026-12-10

Machine: AMD Ryzen 7 4800H with Radeon Graphics, 16 hardware threads, Linux 6.12.118+deb13-amd64, rootless
podman 5.4.2, kind v0.30.0, Kubernetes v1.34.0 (1 control plane and 3
workers, all on this one machine). A 3-member KVCluster. Method:
[docs/e2e.md](docs/e2e.md). Raw data and summary:
[bench/results/e2e-kind-2026-12-10](bench/results/e2e-kind-2026-12-10).

Failover is the time from the fault to the first acknowledged write that was
sent after the old leader stopped answering. Writes go through the client
Service.

| Fault | Count | p50 | p90 | p99 | max |
|---|---|---|---|---|---|
| Leader crash (process exits at once, no hand-off) | 100 | 1.22 s | 1.72 s | 2.95 s | 3.11 s |
| Leader pod force-delete (`--grace-period=0 --force`) | 100 | 178 ms | 303 ms | 343 ms | 352 ms |
| Leader isolated by the fault injector (time to first write) | 20 | 1.31 s | 1.68 s | 1.86 s | 1.86 s |

The two kill rows differ for a reason. A force-delete removes the pod object
at once, but the kubelet still stops the container with SIGTERM, and keel-kv
hands off leadership on SIGTERM. So the force-delete row measures a graceful
hand-off. The crash row is the real failure case: the followers wait for the
election timeout (1 to 2 s with the default 100 ms tick).

The crash tail is above 2 s. In the 2 slowest rounds (2.95 s and 3.11 s), the
election itself took 2.90 s and 3.06 s, and each of them used two raft terms:
the first election ended without a leader and a second one followed. The other
97 rounds with a known term count used one term. The run did not keep the raft
logs, so it does not show why those first elections failed. After a crash, the
time until all 3 members were healthy again was p50 4.0 s and max 44.8 s. The
max is one round in which the failover itself took 1.5 s. The run did not
record why the third member took that long to be ready. See
[docs/e2e.md](docs/e2e.md#slow-rounds-in-the-2026-12-10-runs).

Other results of the same run:

- Scale 3 to 5: 13.6 s until 5 members were healthy and the leader
  reported members 1 to 5. Scale 5 to 3: 0.33 s until members 1 to
  3 remained (the removed pods terminate after that). PVCs of removed
  members were deleted.
- Rolling upgrade (image tag change) under load: 9.3 s, 1
  leader change(s) (leader sequence 1 then 2).
- Isolated leader: a new leader in p50 1.26 s (max
  1.82 s); the isolated leader stepped down in p50
  1.65 s (max 1.98 s).
- Acknowledged writes lost: 0 of 56669 acknowledged probe writes
  (all phases: 55732 while leaders were killed, crashed or isolated, and 937
  during the rolling upgrade), each read back with a linearizable read. This
  test kills processes. It does not cut the power and does not damage files:
  the log of that version could lose confirmed data in such a case (see
  [Faults of older versions](#faults-of-older-versions)).
- Linearizability: porcupine found every recorded history linearizable:
  kills 41821 operations; crashes 40648 operations; partitions 4815 operations; upgrade 1139 operations. Each check took less than 0.1 s.

A second, shorter run on the 1-node cluster of the Terraform module (same
machine, `--phases=basic,kills,crashes --kills=20`, results in
[bench/results/tf-kind-2026-12-10](bench/results/tf-kind-2026-12-10)):
leader crash, 20 rounds, kill to first ack p50 1.29 s, p90 1.72 s, max
1.88 s; leader pod force-delete, 20 rounds, p50 150 ms, p90 179 ms, max
194 ms; 0 of 11495 acknowledged probe writes lost; porcupine Ok on 10176
and 18668 operations.

### The new log, on GitHub runners (2026-12-28)

The runs above used the version before the repair of the log. The same test on
hosted runners with 4 CPUs, 3-member KVCluster, 1 control plane and 3 workers
([results](bench/results/e2e-github-2026-12-28)):

| Fault | Count | p50 | p99 | max |
|---|---|---|---|---|
| Leader crash | 100 | 1.17 s | 1.88 s | 1.92 s |
| Leader pod force-delete | 100 | 104 ms | 136 ms | 144 ms |
| Leader isolated | 20 | 1.11 s | 1.90 s | 1.90 s |

0 of 70,852 acknowledged writes were lost, and porcupine found the histories
(786,015 operations) linearizable. The version before the repair fails this test
on the same runners: after 1 to 4 crashes a member does not start again, because
two processes wrote to one log.

### Loopback, one process (2026-12-10)

`cmd/failover-bench` runs a cluster in one process on loopback and kills the
leader (the node stops; no hand-off). AMD Ryzen 5 3600 (12 threads), Linux
7.3, default ticks. Files: [bench/results](bench/results).

| Cluster | Kills | p50 | p90 | p99 | max | File |
|---|---|---|---|---|---|---|
| 3 nodes | 60 | 1.21 s | 1.61 s | 1.84 s | 1.84 s | [failover-2026-12-10-3nodes.txt](bench/results/failover-2026-12-10-3nodes.txt) |
| 5 nodes | 50 | 1.06 s | 1.33 s | 1.50 s | 1.50 s | [failover-2026-12-10-5nodes.txt](bench/results/failover-2026-12-10-5nodes.txt) |
| 3 nodes, 10 ms tick | 50 | 132 ms | 167 ms | 360 ms | 360 ms | [failover-2026-12-10-3nodes-tick10ms.txt](bench/results/failover-2026-12-10-3nodes-tick10ms.txt) |

Failover is almost all election timeout. Followers must miss heartbeats for a
full randomized timeout before they campaign.

### Throughput

`bench/load` starts a cluster on loopback, runs closed-loop clients and
measures keel and etcd in the same way: 3 members on one NVMe disk (ext4),
real syncs, 256-byte values, 100,000 keys, reads linearizable in both. Members
and clients share 6 cores of a Ryzen 7 4800H. This table is for commit 580419f
(before the new log) and is the median of 3 runs. One point was measured again
because a CPU quota had stopped the cluster. Raw results, 5 members, profile and
commands: [bench/results/2026-12-27-baseline](bench/results/2026-12-27-baseline).

| Clients | keel writes/s (p50 / p99 ms) | etcd 3.7.5 writes/s | keel reads/s | etcd 3.7.5 reads/s |
|---:|---|---|---|---|
| 1 | 76 (11.9 / 16.8) | 206 (3.6 / 14.9) | 2,323 (0.4 / 0.6) | 2,082 (0.5 / 0.7) |
| 16 | 252 (51 / 94) | 775 (19 / 41) | 4,231 (3.0 / 7.3) | 11,277 (1.3 / 3.2) |
| 64 | 930 (78 / 99) | 1,842 (32 / 63) | 4,168 (12 / 26) | 20,216 (2.9 / 7.7) |
| 256 | 2,300 (119 / 449) | 6,270 (41 / 66) | 4,133 (48 / 94) | 27,583 (8.7 / 21.3) |

etcd wins nearly every point. The raft loop of keel waits for each sync, and
each read asks the majority on its own.

`bench/compare.sh` measures several builds in turns on one machine. The same
runs on a GitHub runner with `gh workflow run bench.yml`
([bench.yml](.github/workflows/bench.yml)).

### Monitoring

![Grafana dashboard during the failover load](docs/grafana.png)

The screenshot is from Grafana in the cluster that `deploy/terraform`
created on the kind test host (1 kind node), taken with headless Chromium on
2026-12-10 while the e2e driver ran its leader kill and leader crash phases
against that cluster (`--phases=basic,kills,crashes --kills=20`). The
spikes in leader changes and request latency are the kills and crashes. The
operator action panel shows only reconciles, because this load does not
scale or upgrade the cluster.

### Test quality

Mutation testing with gremlins on `internal/kv`, `internal/controller` and
`internal/kvclient`: efficacy 87.6%, 97.6% and 100%
(360 killed and 35 lived mutants in total, 91.1%). The gate was 80% per
package. The run also covered `internal/history` (100%) and
`internal/e2e` (82.6%). The 50 survivors of all five packages are 25
equivalent mutants, 21 tuning values (timeouts, ratios, limits) and 4 gaps:
1 has a test now, 2 need a file layer that can drop unsynced writes
(fsync), and 1 is an early return after a snapshot restore that raft hides
because it resends lost messages. Machine: a desktop (AMD Ryzen 5 3600),
gremlins with 2 workers, `nice -n 19` and a 4 GB memory cap. Details and the triage of every
survivor: [docs/mutation.md](docs/mutation.md).

## keel-kv: the store

Each member keeps the raft log in memory and on disk. The log on disk is a
chain of frames in 16 MiB segments that are filled with zeros before their
first use. One save is one frame: one write and one `fdatasync`, and only then
a raft message leaves the node. `fdatasync` is enough, because the size, the
blocks and the name of a segment are durable (`fsync` of the file and of the
directory) before the first frame goes into it.

Frame *n+1* is written only after frame *n* is synced. So a good frame *n+1*
proves that frame *n* was on the disk. At the start this separates a write
that a power loss cut short, which is dropped as one unit, from damage to
confirmed data, which stops the start with an error.

Every `--snapshot-every` applied entries the node writes a snapshot file, if
the log is at least as large as the last snapshot. A snapshot counts only when
the log has a mark for it. Then old segments are deleted, and nothing is
rewritten. The in-memory log keeps half an interval for slow followers, until
the next restart. The design is in
[openspec/changes/archive](openspec/changes/archive), the code in
`internal/wal` and `internal/disk`.

What the tests prove: `internal/disk` has a simulated disk that drops, on a
power loss, any subset of the sectors and file names that were not synced. The
log is cut at every disk operation, each bit of a log is flipped, each sector
is zeroed, and each sync fails once. Clusters of three members lose power
together, again and again, and lose no acknowledged write. **No real power cut
was tested.** The simulated disk is a model: a sector of 512 bytes is written
completely or not at all, and a disk that confirms a sync tells the truth.

One process at a time uses a data directory: it holds a lock (`flock`) on it
until it ends. The new pod of a member waits until the old container is gone.

A data directory of a version before 2026-12-27 (`wal.log`) is refused with an
error. There is no migration.

Raft runs with PreVote and CheckQuorum. A leader that loses its quorum steps
down, and a partitioned node cannot disturb the cluster when it returns.

### Flags

| Flag | Default | Meaning |
|---|---|---|
| `--id` | | node ID, > 0 |
| `--client-addr` | `:8080` | client API |
| `--peer-addr` | `:2380` | raft traffic (`POST /raft/message`, protobuf) |
| `--peers` | | all members, this node too: `1=http://kv-0.kv.ns.svc:2380,2=...` |
| `--join` | false | start as a new member of a running cluster (call `/members/add` first) |
| `--data-dir` | `data` | log and snapshots |
| `--snapshot-every` | 10000 | entries between snapshots |
| `--tick`, `--election-ticks` | 100ms, 10 | election timeout is 1 to 2 s |
| `--shutdown-timeout` | 5s | on SIGTERM a leader hands off leadership, then stops |
| `--ready-max-lag` | 1000 | committed entries that may wait to be applied while `/readyz` says ready |
| `--allow-crash` | false | enable `POST /admin/crash` (fault tests only) |

### Client API (JSON over HTTP)

| Request | Answer |
|---|---|
| `PUT /kv/{key}` `{"value":"v"}` | 200 `{"key","value"}` |
| `GET /kv/{key}` | 200 `{"key","value"}`, 404 if missing. Linearizable (raft ReadIndex). |
| `POST /kv/{key}/cas` `{"old","new"}` | 200 `{"ok":true,"value"}` or 409 `{"ok":false,"value":current}`. A missing key compares as `""`. |
| `GET /status` | `{"id","leader","term","commit","applied","members":[{"id","peer_url"}]}` |
| `POST /members/add` `{"id":N,"peer_url":"..."}` | adds a voter |
| `POST /members/remove` `{"id":N}` | removes a member |
| `POST /leader/transfer` `{"to":N}` | returns when N leads |
| `GET /healthz` | 200 while the process runs |
| `GET /readyz` | 200 when the node knows a leader and its applied index is at most `--ready-max-lag` behind its commit index |
| `GET /metrics` | Prometheus |

Followers forward, they do not redirect. A request can go to any node. On a
follower, raft forwards the proposal or the read-index request to the
leader, and the follower answers when it has applied the result. So a
Kubernetes Service can spread clients over all pods.

Errors: 503 with `"applied":false` means that the write did not happen
(raft dropped it). 504 means a timeout, and the outcome is unknown (the write
may still commit). 400 is a bad request.

Metrics: `keel_kv_leader_changes_total`, `keel_kv_is_leader`, `keel_kv_term`,
`keel_kv_commit_index`, `keel_kv_applied_index`,
`keel_kv_proposal_duration_seconds` (histogram),
`keel_kv_http_requests_total{route,code}`,
`keel_kv_http_request_duration_seconds{route}` (histogram),
`keel_kv_snapshots_total`, and Go and process metrics.

### Fault injection

These routes are on the client port and have no authentication. They are
for tests.

- `POST /admin/partition {"drop_peers":[2,3]}` makes the node drop all raft
  traffic to and from those peers (both directions, at this node).
  `POST /admin/heal` clears it. To isolate node 1 from nodes 2 and 3, call
  partition on node 1 only. The e2e test uses this because kindnet (the
  default CNI of kind) does not enforce NetworkPolicy.
- `POST /admin/crash` exits the process at once. It exists only with
  `--allow-crash`.

## keel-operator

```yaml
apiVersion: keel.tonywonguf.dev/v1alpha1
kind: KVCluster
metadata:
  name: kv
spec:
  replicas: 3          # odd, 3 to 7
  image: keel-kv:dev
  storage:
    size: 1Gi
```

For a KVCluster `kv` the operator creates:

- a StatefulSet `kv` (pods `kv-0`, `kv-1`, ...; pod `kv-<i>` is raft member
  `<i+1>`). The keel-kv image is distroless, so an init container copies a
  static busybox shell (`--tools-image`, default `busybox:1.37-musl`) that
  runs the start script.
- a headless Service `kv-peer` (raft traffic, stable pod DNS names) and a
  client Service `kv`.
- a PodDisruptionBudget with `minAvailable` = quorum.

The reconcile loop takes at most one disruptive step per pass, and only when
every member is ready, follows the current leader and is caught up:

- Scale up: add the next member to raft, then raise the StatefulSet
  replicas. The new pod starts with `--join`.
- Scale down: move leadership off the highest member if it leads, remove it
  from raft, then lower replicas. The PVC of a removed member is deleted.
- Rolling upgrade (any change of the pod template, for example the image):
  the StatefulSet uses `OnDelete`. The operator deletes outdated followers
  one at a time, waits until each is back and caught up, then transfers
  leadership to an updated follower and restarts the old leader last.
- With no quorum the operator does nothing and reports `Degraded`.

Status: `replicas`, `readyReplicas`, `leader`, `term`, `members`, `phase`
(Creating, Running, Scaling, Upgrading, Degraded) and the conditions
`Available` and `Progressing`.

Operator flags: `--max-applied-lag` (default 10 entries, how far a member may
be behind the leader commit index and still count as caught up),
`--requeue-busy`, `--requeue-steady`, `--tools-image`, `--kv-extra-args`
(extra flags for every keel-kv process), `--leader-elect`.

Operator metrics: `keel_operator_reconcile_total`,
`keel_operator_reconcile_errors_total`, `keel_operator_actions_total{action}`,
`keel_kvcluster_members`, `keel_kvcluster_ready_members`,
`keel_kvcluster_leader_id`, `keel_kvcluster_quorum`.

Install: `kubectl apply -k config/default` (CRD, RBAC, Deployment in
`keel-system`). Images: `Dockerfile` (keel-kv) and `Dockerfile.operator`.

## Deployment with Terraform and monitoring

[deploy/terraform](deploy/terraform) creates a kind cluster, installs
kube-prometheus-stack with Helm, loads the keel images, installs the
operator, a ServiceMonitor for the operator and a PodMonitor for every
keel-kv pod ([config/monitoring](config/monitoring)), the Grafana dashboard
[deploy/grafana/keel.json](deploy/grafana/keel.json), and a sample
KVCluster.

```sh
test/e2e/build.sh <kind-host>           # static binaries in test/e2e/.stage
cd deploy/terraform
terraform init && terraform apply
terraform destroy
```

The kind cluster is a `terraform_data` resource that runs the kind CLI, not
the `tehcyx/kind` provider. The kind CLI is the tool that the e2e test
already uses with rootless podman. The provider embeds its own copy of the
kind library, which would be a second, untested path. Only the
`hashicorp/helm` provider is downloaded.

Result on the kind host of the e2e test, 2026-12-10, with the
`hashicorp/helm` provider 3.x and kube-prometheus-stack 94.7.1. Logs of
each try are not in the repo; this is the record:

1. `terraform validate` passed.
2. Apply with the 4-node kind config of the e2e test: `kind create cluster`
   failed, because the host journal did not show the systemd start line of
   the control-plane node. Fix: the node containers now use the k8s-file
   log driver ([test/e2e/kind-containers.conf](test/e2e/kind-containers.conf)).
3. Apply with 4 nodes again: complete, but the Prometheus config reloader
   failed with "couldn't initialize inotify: too many open files". All
   rootless kind nodes share the inotify limit of one host user. Then
   `terraform destroy`: 6 resources destroyed.
4. The module now uses a 1-node cluster
   ([deploy/terraform/kind.yaml](deploy/terraform/kind.yaml)). Apply:
   complete, all targets of the PodMonitor and the ServiceMonitor up.
   During this try, `test/e2e/build.sh` deleted the Terraform state on the
   host (fixed: it no longer removes `deploy/`), so this cluster was
   deleted with `kind delete cluster`, not with `terraform destroy`.
5. Clean cycle: `terraform init`, `terraform validate`, `terraform apply`
   created 6 resources (kind cluster 41 s, images 33 s, Helm release
   111 s). The e2e driver ran 20 leader kills and 20 leader crashes against
   this cluster with no failures (results:
   [bench/results/tf-kind-2026-12-10](bench/results/tf-kind-2026-12-10)).
   The screenshot in [Monitoring](#monitoring) is from this run. Then
   `terraform destroy`:
   6 resources destroyed, no kind cluster left.

The dashboard shows leader changes, the leader of each pod, the commit index,
the apply lag (commit minus applied), the request rate by route and code,
the server-side request latency (p50 and p99), the write latency from
proposal to apply, the raft term, and the operator member and action
metrics.

## Tests

From a new clone:

```sh
make test
```

`make test` downloads kube-apiserver and etcd 1.37.0 into `./bin/k8s` if they
are not there, then runs all Go tests with the race detector. It needs Go
1.27.4 or later, `make`, `sh` and a C compiler (for the race detector). The
Makefile pins the versions of `setup-envtest`, `controller-gen` and the
envtest binaries. `TestEnvtest` starts a real kube-apiserver, which does not
start on a system with no default network route.

- keel-kv component tests: the simulated disk, the log and the snapshot files
  (see above), the state machine, every HTTP handler with a fake backend,
  readiness, the crash route, request metrics.
- keel-kv cluster tests (3 and 5 nodes in one process on loopback): put and
  get through every node, leader kill with no lost acknowledged writes,
  restart and catch-up (also by a snapshot of more than 64 MiB), power loss of
  all members at once, damaged files, graceful stop with a dead follower,
  full-cluster restart, leader partition and heal, add and remove a member,
  leader transfer.
- Linearizability in one process: 6 clients do put, get and cas on 3 keys
  while the leader is killed and restarted 4 times; porcupine checks the
  history.
- Operator: reconcile tests with a fake client and a fake keel-kv API
  (scale up and down, repair of a missing member, leader-aware upgrade,
  no action without quorum, status), the start script with a stub keel-kv,
  and an envtest suite against a real kube-apiserver.
- End-to-end on kind: see [docs/e2e.md](docs/e2e.md).
- GitHub runs the unit tests and a short end-to-end test (5 pod kills, 5
  crashes, 2 partitions) for each pull request. The long run is
  `gh workflow run e2e.yml --ref BRANCH -f kills=100 -f partitions=20`
  ([.github/workflows](.github/workflows)).
- Mutation testing: see [docs/mutation.md](docs/mutation.md).

## Faults of older versions

Versions before 2026-12-27 had these faults in the log and the snapshots. Each
one has a test now that failed on commit 580419f. The end-to-end runs of
2026-12-10 did not find them, because they kill processes and do not cut the
power.

- Of 2,960 single flipped bits in a log of 10 entries, 369 cut the log at that
  place, and the start reported success. A damaged length looked like a torn
  write.
- A power loss in the middle of a save could leave a new commit index next to
  an old entry that was never committed.
- A damaged newest snapshot started a member on an older state with no error,
  or stopped it although a second snapshot was there.
- A crash between a received snapshot and the new log left a member that did
  not start again after its next write.
- Zeros at the end of the log, which a file system can leave after a power
  loss, stopped the start.
- Two processes could use one data directory. After a forced delete of a pod,
  Kubernetes starts the new pod while the old container still runs, on the
  same volume. Both wrote to the log, and the member did not start again
  (`bad record length 0`). The end-to-end test found this one in its third
  crash on a machine with a fast disk. Now a process locks its directory, and
  a second process waits.
- A snapshot over 64 MiB never reached a follower.
- SIGTERM on a leader with a dead follower: the leader could hand over to the
  dead one (8 of 16 tries).
- A scale-up with a pod that never starts could not be taken back.

## Known limits

- **One machine.** The kind cluster runs all nodes as containers on one
  host. The network between pods is a bridge on that host, with no real
  latency, loss or bandwidth limit. Real clusters on several machines will
  have higher and more variable numbers.
- **Loopback numbers are not pod numbers.** The loopback benchmark runs all
  nodes in one process.
- **Crash model.** The crash test exits the process (`os.Exit`). The kernel
  keeps the page cache, so data that keel-kv wrote but the disk did not
  store yet survives. A power loss is tested only with a simulated disk.
- **The last frame.** If the disk loses a complete sector of the very last
  frame after it confirmed the sync, one member cannot tell this from a torn
  write and drops the frame. The other members still have it.
- **A damaged member does not repair itself.** It refuses to start. The way
  back is to remove the member, delete its volume and add it again.
- **A new member votes at once.** A scale-up counts the new member in the
  quorum before its pod is ready. If the pod never starts, set the old size
  again: the operator then removes the member.
- **The operator uses a raft id again.** A scale-down followed by a scale-up
  gives the new pod the id of the removed one. A member that was away during
  both steps still counts the vote of the new pod as that of the old one, and
  could help to elect a leader without all confirmed writes. Make sure that all
  members are healthy before you scale (the operator does this check too).
- **A cluster with one member** can answer a read in the first moments after a
  restart with a state that misses the last write. The write is not lost. The
  raft library checks the term of the commit index only for larger groups. The
  operator starts no cluster with less than 3 members.
- **No TLS and no authentication.** Client, peer and admin traffic is plain
  HTTP. The fault-injection routes are open to anyone who can reach the
  client port. Do not expose keel-kv outside a trusted network.
- **Partitions are simulated in keel-kv.** The fault injector drops raft
  messages inside the process. It does not drop client traffic or DNS, and
  it is not a network partition at the packet level.
- **Not tested:** clusters of 7 members, disk-full and slow-disk faults on real disks,
  clock jumps, the loss of a PVC (a member that restarts with an empty data
  directory; it can then vote again although it lost its votes), concurrent scale and upgrade, an operator restart in the middle
  of a step in Kubernetes (a reconcile test resumes interrupted scale steps
  with a fake client, `TestResumesInterruptedScaleSteps`, but no e2e test
  kills the operator), and faults under more load than the small rate of the
  e2e test (about 104 writes per second).
- **Terraform on one host only.** The module was applied on one machine
  with rootless podman and a 1-node kind cluster. A 4-node cluster with
  kube-prometheus-stack does not fit in the default inotify limit of one
  host user (128 instances). The module was not tested with docker or on
  a cloud cluster.
- **Small values.** All tests use short keys and values (up to 256 bytes).
  Large values are not measured.
