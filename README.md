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

## How it works

```mermaid
flowchart LR
  C[HTTP handlers] -- "writes, reads" --> L[loop: raft and all rules]
  L -- "entries, votes, marks" --> W[log goroutine]
  W -- "one frame, one fdatasync" --> D[(log segments)]
  W -- "synced" --> L
  L -- "same entries, at the same time" --> P[one TCP stream per peer]
  P -- "acks" --> L
  L -- "committed entries" --> M[memory table]
  L -- "one flush, one merge" --> J[job goroutines]
  J --> T[(sorted table files)]
  J -- "list of files: a mark in the log" --> L
  L -- "view: memory tables and files" --> C
  C -- "reads blocks" --> T
```

**One log, one tree.** The raft log is also the write-ahead log of a
log-structured merge tree. There is no second log and no snapshot file.

**A write** goes to the loop. The loop proposes all writes that wait together.
The leader writes them to its log and sends them to the followers at the same
time. Each member puts everything that waits into one frame with one sync. When
a majority has the entry, the loop puts it into the memory table and answers.
So one write costs one sync and one round trip, and many writes share both.

**A read** joins the next leadership check (raft ReadIndex), which all waiting
reads share. No clock is part of the promise. Then the handler gets a view: two
memory tables and a list of files that never change. It reads them without the
loop, so a slow disk read does not stop raft.

**A flush** starts when the memory table has 64 MiB. A job writes it as a sorted
file and syncs it. Then the list of all files goes into the raft log as a mark.
When the mark is on the disk, the files count and the older log is deleted. A
merge of files ends in the same way. One flush can run beside one merge, so a
long merge does not stop the writes. After a crash the newest mark says which
files count, and the member deletes all others.

**A follower that is too far behind** gets the table files as they are, block
checksums included, over its own connection.

**A dead leader.** When the port of the leader refuses connections and its
streams are closed, the other members start the pre-vote at once. This is a
hint and no proof: a member that still hears the leader refuses. If the machine
is dead or cut off, there is no such sign, and the election timeout of 1 to 2 s
counts.

### The log

The log is a chain of frames in 16 MiB segments that are filled with zeros and
synced before their first use. So a frame changes no metadata, and `fdatasync`
is enough. On ext4 this is 4 times faster than a file that grows.

Frame *n+1* is written only after frame *n* is synced. So a good frame *n+1*
proves that frame *n* was on the disk. At the start this separates a write that
a power loss cut short, which is dropped as one unit, from damage to confirmed
data, which stops the start with an error.

### Map of the code

| Capability | Rules | Code | Tests |
|---|---|---|---|
| [durable-log](openspec/specs/durable-log/spec.md) | power loss, damage, failed syncs | `internal/wal`, `internal/disk` | each bit flipped, power loss at each disk operation |
| [storage-engine](openspec/specs/storage-engine/spec.md) | tables, merges, views, copies | `internal/lsm` | against a map after each step |
| [replicated-store](openspec/specs/replicated-store/spec.md) | linearizable, no lost write, failover | `internal/store` | simulation, real clusters, porcupine |
| [membership](openspec/specs/membership/spec.md) | ids, learners, one step at a time | `internal/store/member.go`, `internal/controller` | simulation, fake and real API server, kind |

Read `internal/store/member.go` first. It has all rules of one member and no
goroutine, clock or file. `node.go` connects it to the real world, and
`sim_test.go` to a simulated one.

One process at a time uses a data directory: it holds a lock (`flock`) on it
until it ends. The new pod of a member waits until the old container is gone.

### Why it is built like this

[openspec/changes/archive](openspec/changes/archive) has the three designs that
were compared, the reasons, and the faults that the simulation found in the
first version of this design. In short:

- **etcd raft library**: it does no I/O and has no threads, so a simulation
  controls it completely.
- **Own merge tree and not Pebble**: Pebble has its own log, so each write needs
  a second sync or a manual tie to the raft log. A product with a team should
  take Pebble.
- **ReadIndex and not leader leases**: a lease saves one round trip, but then
  the promise depends on clocks.
- **No range splits**: one raft group. The leader takes all writes, so more
  members do not give more throughput.

## The store: keel-kv

### Flags

| Flag | Default | Meaning |
|---|---|---|
| `--id` | | raft id, > 0 |
| `--peers` | | the first members, this one too: `1=http://kv-0.kv.ns.svc:2380,2=...` |
| `--join` | false | start as a new member of a running cluster (call `/members/add` first) |
| `--peer-url` | | with `--join` and no `--id`: the own address, to ask the members at `--peers` for the id |
| `--client-addr`, `--peer-addr` | `:8080`, `:2380` | client API, raft traffic |
| `--data-dir` | `data` | log and tables |
| `--tick`, `--election-ticks` | 100ms, 10 | election timeout is 1 to 2 s |
| `--shutdown-timeout` | 5s | on SIGTERM a leader hands off leadership, then stops |
| `--ready-max-lag` | 1000 | committed entries that may wait to be applied while `/readyz` says ready |
| `--allow-crash` | false | enable `POST /admin/crash` (fault tests only) |

### Client API

| Request | Answer |
|---|---|
| `PUT /kv/{key}` `{"value":"v"}` | 200 `{"key","value"}` |
| `GET /kv/{key}` | 200 `{"key","value"}`, or 404 |
| `DELETE /kv/{key}` | 200, also if the key does not exist |
| `POST /kv/{key}/cas` `{"old","new"}` | 200 `{"ok":true,"value"}` or 409 `{"ok":false,"value":current}`. A missing key compares as `""`. |
| `GET /kv?start=a&end=b&limit=100` | keys in order from one point in time, and `next` if there are more |
| `GET /status` | `{"id","leader","term","commit","applied","members":[{"id","peer_url","learner"}]}` |
| `POST /members/add` `{"peer_url","learner":true}` | adds a member with the next free id, here without a vote |
| `POST /members/promote`, `/members/remove` `{"id":N}` | gives a learner its vote, or removes a member |
| `POST /leader/transfer` `{"to":N}` | returns when N leads |
| `GET /healthz`, `/readyz`, `/metrics` | process runs, member can serve, Prometheus |

With `Content-Type: application/octet-stream` a PUT takes the raw bytes, and
with this `Accept` header a GET returns them. In JSON, a value that is not text
is in `bytes` (base64). A key has at most 1 KiB, a value at most 1 MiB.

All keys calls are linearizable on every member. A follower forwards the request
through raft, so a Kubernetes Service can spread clients over all pods.

Errors: 503 with `"applied":false` means that the write did not happen. 504 or a
broken connection means that the outcome is unknown. 400 is a bad request.

### Fault injection

These routes are on the client port and have no authentication. They are for
tests.

- `POST /admin/partition {"drop_peers":[2,3]}` makes the member drop all raft
  traffic to and from these peers. `POST /admin/heal` ends it.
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

- a StatefulSet `kv` (pods `kv-0`, `kv-1`, ...). The keel-kv image is distroless, so an init container copies a
  static busybox shell (`--tools-image`, default `busybox:1.37-musl`) that
  runs the start script.
- a headless Service `kv-peer` (raft traffic, stable pod DNS names) and a
  client Service `kv`.
- a PodDisruptionBudget with `minAvailable` = quorum.

The reconcile loop takes at most one disruptive step per pass, and only when
every member is ready, follows the current leader and is caught up:

- Scale up: add a member without a vote for the next pod, then raise the
  StatefulSet replicas. The new pod asks the cluster for its raft id. When it
  has caught up, it gets its vote.
- Scale down: move leadership off the last pod if it leads, remove its member
  from raft, then lower replicas. The PVC of a removed member is deleted. Its
  raft id is never used again.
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

- **Simulation** (`internal/store/sim_test.go`). A complete cluster runs in one
  goroutine: the real rules, log and tree of each member, with a simulated
  network, clock and disk. One random seed gives the order of all events, so a
  failure can be repeated exactly. Members lose power in the middle of a disk
  operation, disks become full or slow, messages get lost, members come and go.
  After each step the test compares each applied entry, each tree and each
  answer with one reference list. `go test ./internal/store -run
  'TestSimulation$' -sim.seeds=1000` runs more seeds, `-sim.first=N` starts at
  another one.
- **Planted faults** (`planted_test.go`). The test puts a known fault into the
  code, for example "acknowledge before the sync", builds it, and fails if the
  simulation does not find it.
- **Parts**: each bit of the log and of a table flipped, power loss at each disk
  operation, a failed sync at each sync, the tree against a map.
- **Real clusters** (3 and 5 members in one process, on loopback with real
  files): leader kill, restart, partition, power loss of all members, files for
  a member that is far behind, graceful stop with a dead follower, no needless
  election with a restarted port, lost packets or a slow disk. For
  linearizability, 6 clients work on 3 keys while the leader dies 4 times, and
  porcupine checks the history.
- **Between goroutines**: the simulation has one goroutine, so it cannot find a
  fault between a reader and a writer. For this, 64 clients work for 5 s without
  a pause, and porcupine checks about 500,000 operations (80,000 with the race
  detector). The first version of the memory table had such a fault. The race
  detector did not see it, because all pointers are atomic. This test does.
- **Operator**: reconcile tests with a fake client and a fake keel-kv API, the
  start script with a stub, and an envtest suite against a real kube-apiserver.
- **End-to-end on kind**: [docs/e2e.md](docs/e2e.md).
- **On GitHub**, for each pull request: the unit tests, 10,000 simulated
  clusters with new seeds, and a short end-to-end test (5 pod kills, 5 crashes,
  2 partitions). The long run is
  `gh workflow run e2e.yml --ref BRANCH -f kills=100 -f partitions=20`
  ([.github/workflows](.github/workflows)).
- **Mutation testing**: [docs/mutation.md](docs/mutation.md).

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
- A cluster with one member could answer a read in the first moments after a
  restart with a state that misses the last write. The raft library lets the
  reads of a new leader wait, but not in a group of one.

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
- **A damaged member does not repair itself.** It refuses to start. The way back
  is to remove the member, delete its volume and add a new one, which gets a new
  id. The operator does not do this.
- **A lost volume.** A member that starts with an empty directory under its old
  id does not know its old votes and entries, and it does not notice this. Do
  not let it start. Remove it and add a new one.
- **One raft group.** The leader takes all writes. More members do not give more
  throughput.
- **A slow disk of the leader slows all writes.** The leader applies an entry
  only when its own log has it. It loses its place only when a sync takes
  longer than the election timeout.
- **Memory.** The log since the last flushes stays in memory, next to the memory
  tables. With the default of 64 MiB for a table a member needs 0.5 to 1 GiB
  under a load of writes. Values are not cached: the page cache of the system
  does this.
- **Less than etcd.** No history of old versions, no watch, no leases, no
  transactions over several keys except compare-and-swap of one key.
- **No migration.** The data directories of versions before this one are
  refused.
- **No TLS and no authentication.** Client, peer and admin traffic is plain
  HTTP. The fault-injection routes are open to anyone who can reach the
  client port. Do not expose keel-kv outside a trusted network.
- **Partitions are simulated in keel-kv.** The fault injector drops raft
  messages inside the process. It does not drop client traffic or DNS, and
  it is not a network partition at the packet level.
- **Not tested:** clusters of 7 members, disk-full and slow-disk faults on real disks,
  clock jumps, concurrent scale and upgrade, an operator restart in the middle
  of a step in Kubernetes (a reconcile test resumes interrupted scale steps
  with a fake client, `TestResumesInterruptedScaleSteps`, but no e2e test
  kills the operator), and faults under more load than the small rate of the
  e2e test (about 104 writes per second).
- **Terraform on one host only.** The module was applied on one machine
  with rootless podman and a 1-node kind cluster. A 4-node cluster with
  kube-prometheus-stack does not fit in the default inotify limit of one
  host user (128 instances). The module was not tested with docker or on
  a cloud cluster.
