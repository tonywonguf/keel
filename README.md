# keel

keel is a replicated key-value store and a Kubernetes operator that runs it.

- **keel-kv** is the store. It uses the raft library of etcd
  ([etcd-io/raft](https://github.com/etcd-io/raft) v3.7.0) and has its own log,
  its own merge tree on the disk, and an HTTP API.
- **keel-operator** manages a `KVCluster` custom resource. It creates a
  StatefulSet, Services and a PodDisruptionBudget, changes the raft
  membership one member at a time when you scale, and does a rolling upgrade
  that moves leadership away from a pod before it restarts it.

This README gives only numbers that a test measured. Each number names its
file. The [known limits](#known-limits) section says what is not tested.

## Results

The raw data and the commands are in the named folders. "Old" is commit 580419f,
the version before the redesign of 2026-12-27, measured on the same machine.
"New" is commit 19ba082.

### Throughput and latency

`bench/load` starts the members as separate processes on one machine, with real
syncs, 256-byte values and 100,000 keys. In all three systems, a write is
confirmed after a majority has synced it, and reads are linearizable. Operations
per second (p50 / p99 in ms), median of 5 rounds in turns:

| Load | Old | New | etcd 3.7.5 |
|---|---|---|---|
| 3 members, writes, 1 client | 739 (1.28 / 3.41) | 1,531 (0.58 / 2.38) | 1,390 (0.67 / 1.81) |
| 3 members, writes, 64 clients | 2,414 (21.9 / 57.2) | 17,946 (3.18 / 10.1) | 11,357 (5.12 / 15.2) |
| 3 members, writes, 256 clients | 2,500 (89.3 / 697) | 24,291 (9.14 / 31.8) | 15,767 (15.1 / 36.8) |
| 3 members, reads, 1 client | 2,959 (0.33 / 0.46) | 4,383 (0.22 / 0.31) | 2,675 (0.37 / 0.50) |
| 3 members, reads, 64 clients | 5,659 (9.10 / 21.8) | 35,409 (1.50 / 6.07) | 23,995 (2.34 / 7.27) |
| 3 members, reads, 256 clients | 5,540 (36.2 / 76.0) | 43,775 (4.82 / 20.0) | 31,657 (7.35 / 20.6) |
| 5 members, writes, 256 clients | 1,567 (140 / 1201) | 18,674 (12.1 / 38.5) | 11,987 (20.2 / 46.2) |
| 5 members, reads, 256 clients | 3,786 (75.6 / 103) | 39,662 (5.34 / 21.3) | 28,608 (8.02 / 22.3) |
| 3 members, 1,000 writes/s: latency only | 2.17 / 577 | 1.29 / 6.37 | 1.14 / 7.14 |

The machine is a GitHub runner with 4 CPUs (Xeon 8573C) and a virtual disk. The
members and the clients share the CPUs. Everybody can do this again with
`gh workflow run bench.yml`. There were three such runs on three machines. The
table is the run in the middle, by writes with 256 clients;
[all three are here](bench/results/2026-12-28-one-log-one-tree). In all of them
keel had 1.2 to 1.6 times the throughput of etcd from 16 clients on. With one
writing client the two are close, and etcd had the better p99 in two of the
three runs.

The same on a laptop with a real disk (Ryzen 7 4800H, 6 cores, NVMe disk Samsung 990
PRO, ext4), [median of 5 rounds](bench/results/2026-12-28-one-log-one-tree/laptop):

| Load | Old | New | etcd 3.7.5 |
|---|---|---|---|
| 3 members, writes, 1 client | 77 (11.9 / 20.0) | 317 (3.15 / 6.25) | 206 (3.72 / 16.1) |
| 3 members, writes, 64 clients | 931 (77.4 / 99.0) | 9,064 (6.25 / 15.1) | 1,857 (32.1 / 60.9) |
| 3 members, writes, 256 clients | 2,244 (119 / 450) | 20,819 (11.5 / 29.9) | 6,215 (41.6 / 71.6) |
| 3 members, reads, 1 client | 2,320 (0.42 / 0.60) | 3,748 (0.26 / 0.37) | 2,067 (0.46 / 0.76) |
| 3 members, reads, 64 clients | 4,068 (12.2 / 27.1) | 28,646 (1.96 / 6.82) | 20,385 (2.88 / 7.71) |
| 3 members, reads, 256 clients | 4,110 (48.0 / 95.2) | 35,420 (6.27 / 21.9) | 27,458 (8.67 / 21.6) |

A sync costs much more here than on the virtual disk, so the difference for
writes is larger.

Why keel is faster than etcd here:

- **A cheaper sync.** The log segments of keel are full of zeros before their
  first use, so a sync changes no metadata of the file system. etcd reserves its
  log space with `fallocate`, and then each sync also writes the journal of the
  file system. On the runner the first kind takes 0.18 ms and the second 0.42 ms, on
  the laptop 1.4 ms and 5.4 ms (`machine.txt`).
- **Less work for each request.** keel keeps no old versions of a key and no index
  of all keys in memory, and it has no watch and no transactions. A store with
  the functions of etcd loses a part of this advantage.
- **Not the number of syncs.** Counted with ptrace, one write of one client costs
  one sync on each member in all three systems. With 64 clients the syncs of all
  members for each write are 2.1 (old), 0.34 (new) and 0.41 (etcd).
- **Not the load tool.** The benchmark tool of etcd measures less for etcd (9,399
  writes per second) than `bench/load` does (12,194) on the same machine.

In a run of 5 minutes with 3,000 writes of 1 KiB per second, the merges work all
the time. keel had 0.86 ms / 23.3 ms (p50 / p99) and etcd 1.57 ms / 43.4 ms, median
of 5 rounds. keel wrote 30 percent more bytes to the disk.

### Data larger than memory

3 members with 4 GB of data each (4 million values of 1 KiB) and a limit of 512 MB
of memory each, page cache included. 64 clients. Four runs on four machines, 100
rounds together, no error:

| | Median of each run | Worst round |
|---|---|---|
| Writes per second | 6,374 to 7,411 | 2,023 |
| Reads per second | 7,625 to 9,193 | 6,813 |
| Restart of a member until it is ready | 2.0 to 3.2 s | 4.4 s |

The old version kept all data in memory, so it cannot do this. etcd is not made
for it: with 2 GB for each member it was faster at first (15,444 reads and 7,850
writes per second), but a restarted member was not ready after 5 minutes.

### Failover on Kubernetes

A 3-member KVCluster on kind, 1 control plane and 3 workers. The time is from
the fault to the first confirmed write that was sent after the old leader
stopped to answer. Method: [docs/e2e.md](docs/e2e.md).

| Fault | Old log, repaired: p50 / p99 | New: p50 / p99 | New: max |
|---|---|---|---|
| Leader process dies, no hand-off | 1.17 s / 1.88 s (100 times) | 43 ms / 131 ms (200 times) | 141 ms |
| Leader pod deleted (SIGTERM, hand-off) | 104 ms / 136 ms (100) | 83 ms / 125 ms (200) | 131 ms |
| Leader isolated, no sign for the others | 1.11 s / 1.90 s (20) | 1.25 s / 1.79 s (40) | 1.79 s |

Both columns are from [GitHub runners](bench/results/e2e-github-2026-12-28) with
4 CPUs. The new one has two complete runs. On a laptop, the version before the
repair had 1.22 s / 2.95 s for a crash
([2026-12-10](bench/results/e2e-kind-2026-12-10)). On the GitHub runners that
version did not finish: after 1 to 4 crashes two processes wrote to one log.

A dead process closes its port, and the other members use this sign. A machine
that is off or cut off gives no sign, so there the election timeout counts, as
before.

Scale 3 to 5: 11.2 to 12.8 s. Rolling upgrade under load: 17.9 and 18.2 s
(11.6 s with the old log).

### No lost writes

- **Kubernetes**: 0 of 129,044 confirmed writes lost in 200 leader crashes, 200
  pod deletes and 40 partitions. Porcupine found the history of 1.4 million
  operations of 6 clients linearizable.
- **Simulation**: 10,000 clusters with 59,577 power losses, 47,632 partitions and
  193,432 leaders, no failure
  ([counts](bench/results/2026-12-28-one-log-one-tree/simulation.txt)). The same
  simulation finds each of 23 faults that a test plants in the code.
- **Real files, simulated power loss** of all 3 members at the same time under
  load, 15 times: 0 of 19,159 confirmed writes lost.
- **Not done**: no real power cut. See [known limits](#known-limits).

### Monitoring

![Grafana dashboard during the failover load](docs/grafana.png)

The dashboard on 2026-12-10, while the end-to-end test killed the leader. The
spikes in leader changes and request latency are the kills.

### Test quality

Mutation testing: a tool changes one operator or condition at a time, and the
tests must fail. 81 to 100 percent for each package. Each survivor has a reason in
[docs/mutation.md](docs/mutation.md).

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

**When the merges fall behind**, the leader takes fewer writes. It counts the
data that waits for a merge, on a majority of the members, and the more there is
the lower is the rate. So the writes become slower, but they do not stop.

**A follower that is too far behind** gets the table files as they are, block
checksums included, over its own connection.

**A dead leader.** When the port of the leader refuses connections and its
streams are closed, the other members start the pre-vote at once, one after the
other. This is a hint and no proof: a member that still hears the leader
refuses. If the machine is dead or cut off, there is no such sign, and the
election timeout of 1 to 2 s counts.

**The writes that were with the dead leader** are proposed again. The first
entry of the new term proves which of them can never happen any more. So a
client of another member gets a normal answer and no timeout.

### The log

The log is a chain of frames in 16 MiB segments that are filled with zeros and
synced before their first use. So a frame changes no metadata, and `fdatasync`
is enough. On ext4 this is 4 times faster than a file that grows. All large
files, segments and tables, are synced in steps of 512 KiB. A disk answers its
syncs in order, so one sync of 16 MiB held up the writes of the clients.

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
| `--pprof-addr` | off | address for Go profiles (net/http/pprof) |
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

Tested on 2026-12-10 with the `hashicorp/helm` provider 3.x and
kube-prometheus-stack 94.7.1 on rootless podman: `terraform init`, `validate` and
`apply` created 6 resources (kind cluster 41 s, images 33 s, Helm release 111 s),
all monitoring targets were up, the end-to-end driver ran 20 leader kills and 20
leader crashes ([results](bench/results/tf-kind-2026-12-10)), and `destroy`
removed all 6 resources. The module uses a kind cluster with 1 node, because all
rootless nodes share the inotify limit of one user, and 4 nodes with the
monitoring stack need more than the default of 128 instances.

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
- **Throughput is for one machine too.** All members share one disk and the same
  CPUs, and the network is loopback. With a real network each write also waits
  for one round trip between the members.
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
- **Overload.** When clients write faster than the disk can merge, keel-kv makes
  the writes slower (`keel_kv_merge_debt` shows it). The rate that lasts is
  much lower than the rate of a short test.
- **Memory.** The log since the last flushes stays in memory, next to the memory
  tables. With the default of 64 MiB for a table a member needs 0.5 to 1 GiB
  under a load of writes. keel-kv reads the memory limit of its container and
  collects garbage earlier when it comes near. Values are not cached: the page
  cache of the system does this.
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
  e2e test (about 750 operations per second).
- **Terraform on one host only.** The module was applied on one machine
  with rootless podman and a 1-node kind cluster, and not with docker or on a
  cloud cluster.
