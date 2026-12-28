# Mutation testing

First run: 2026-12-10. Procedure: the `mutation-testing` skill. Tool: gremlins
(the `dev` build in `~/go/bin`, the same build that the ferry repo used).
Scope: the Go files of `internal/kv`, `internal/controller` and
`internal/kvclient`, test files excluded. A second run also covers the new
packages `internal/history` and `internal/e2e`.

Each run used a scratch `HOME`, `GOCACHE`, `GOPATH` and `TMPDIR`,
`nice -n 19`, 2 workers with 2 CPUs each, and `memcap --mem 4G`. The scratch
folders were on disk under `~/.cache/keel-mut` and not under `/tmp`. On the
build machine `/tmp` is a small tmpfs with a quota, and the first try failed
there with "disk quota exceeded" while it built the Kubernetes packages.
`GOMODCACHE` pointed to the existing module cache (read only in practice),
so that the run did not download every module again. The runs used
`--test-selection` (only the tests that execute the mutated line) and
`--test-memory-limit 2G`. Script: one `gremlins unleash` per package:

```sh
HOME=$S/home GOCACHE=$S/gocache GOPATH=$S/gopath TMPDIR=$S/tmp \
GOMODCACHE=$HOME/go/pkg/mod GOTOOLCHAIN=local \
KUBEBUILDER_ASSETS=$PWD/bin/k8s/1.37.0-linux-amd64 \
  nice -n 19 memcap --mem 4G --timeout 14400 -- \
  gremlins unleash --workers 2 --test-cpu 2 --test-selection \
  --test-memory-limit 2G -E '_test\.go$' -o $S/<run>-<pkg>.json ./internal/<pkg>
```

Efficacy is killed / (killed + lived). Not covered and not viable mutants
do not count.

## Run of 2026-12-27: log, snapshots, load tool

New packages and the new snapshot file, same tool and rules, 5 workers, real
home hidden. `internal/kv/node.go` and `transport.go` were not run again: the
next change replaces them.

| Files | Killed | Lived | Timed out | Efficacy |
|---|---|---|---|---|
| `internal/disk` | 63 | 15 | 0 | 80.8% |
| `internal/wal` | 172 | 9 | 5 | 95.0% |
| `internal/kv/snapshot.go` | 64 | 10 | 0 | 86.5% |

- `internal/wal`: a first run (81.9%) showed that no test checked why a start
  refuses a log. The new table tests in `frame_test.go` and the error texts in
  `TestDamagedFiles` found a real mistake: an empty oldest segment in front of
  other segments was accepted. One of the 9 survivors was a gap (a segment
  with no entries could be deleted) and has a test now
  (`TestSegmentWithoutEntriesStays`). The other 8 are equivalent: they compare
  an empty rest, write the same bytes again, or prepare a segment of the same
  size again.
- `internal/kv/snapshot.go`: 5 survivors were gaps (lengths inside a block with
  a good checksum) and have tests now (`TestCutString`,
  `TestSnapshotForgedBlocks`). The others are sizes of buffers and limits.
- `internal/disk`: 11 survivors are in the simulated disk (growth of buffers,
  the coin that keeps a sector) and 4 in error paths of the real one that need
  a broken disk (a short read with `O_DIRECT`, a failed close).

## Results of 2026-12-10

Run 1 is the code before the triage. Runs 2 to 4 are after new tests. Each
row is the last run of that package.

| Package | Run | Killed | Lived | Timed out | Not covered | Not viable | Efficacy | Wall time |
|---|---|---|---|---|---|---|---|---|
| `internal/kv` | 4 (3d1ac65) | 227 | 32 | 0 | 3 | 9 | 87.6% | 766 s |
| `internal/controller` | 2 (a236d4b) | 122 | 3 | 0 | 6 | 4 | 97.6% | 509 s |
| `internal/kvclient` | 2 (a236d4b) | 11 | 0 | 0 | 0 | 3 | 100.0% | 4 s |
| `internal/history` | 2 (a236d4b) | 11 | 0 | 0 | 0 | 0 | 100.0% | 2 s |
| `internal/e2e` | 4 (0d48f20) | 71 | 15 | 0 | 13 | 3 | 82.6% | 167 s |

Run 1 (before the triage): `internal/kv` 85 killed, 25 lived (77.3%);
`internal/controller` 106 killed, 9 lived (92.2%); `internal/kvclient` 10
killed, 1 lived (90.9%). Run 1 counted fewer `internal/kv` mutants as
viable (154 not viable), because a type error in one mutated file made
many mutants fail to build in that run.

Gate: 80% efficacy for each package in scope. Every package passes: `internal/kv` 87.6%,
`internal/controller` 97.6%, `internal/kvclient` 100%. Together the three
packages in scope have 360 killed and 35 lived mutants (91.1%). The two
packages outside the scope also pass: `internal/history` 100% and
`internal/e2e` 82.6%. Every survivor is triaged below.

## Tests that the survivors caused

From run 1 and run 2:

- `internal/kv`: transport snapshot reports and unknown or dropped peers,
  `addPeer` with a changed URL, client error bodies and content type,
  `Config` defaults, readiness (`TestReady`), the WAL after `Close`, an
  empty HardState that is not saved, leader-change and is-leader metrics,
  node URLs, the crash route, the latency histogram.
- `internal/controller`: a stale leader claim is ignored, repair of a
  missing high member, a repair error is returned, the transfer target, the
  default tools image is static, the extra keel-kv arguments.
- `internal/kvclient`: a successful range call.

From run 3:

- `internal/kv`: `ctxErr` keeps errors that are not context errors
  (`TestCtxErr`); only the removed node marks itself removed
  (`TestMembership`); one snapshot per `SnapshotEvery` entries
  (`TestRestartCatchUpWithSnapshot`); `Shutdown` of the leader hands off
  leadership before it returns (`TestLeaderTransfer`); WAL replay with a
  snapshot and no entries, and with a log that starts at the snapshot index
  (`TestWALReplay`); `WALState.Empty` (`TestWALStateEmpty`);
  `storedEntries` with exactly one entry (`TestStoredEntries`).
- `internal/e2e`: the probe sequence, the skip counter, the
  `FirstAckAfter` boundary, a lone client whose cas operations all succeed
  (this found that the workload did not remember the value of its own
  successful put).

## Survivors and their triage

Classes: equivalent (no test can see a difference), tuning value (a timeout,
a ratio or a limit: a change gives a different but correct behavior), gap
(behavior that a test could check but does not).

Survivors by class: 25 equivalent, 21 tuning value, 1 gap, 2 gap that is not testable here, 1 gap with a test that was added after the run.

### `internal/kv`

| Mutant | Type | Class | Reason |
|---|---|---|---|
| `transport.go:58:15` | ARITHMETIC_BASE | tuning value | HTTP client timeout for peer messages (2 s). |
| `transport.go:61:29` | ARITHMETIC_BASE | tuning value | idle connection timeout of the peer transport. |
| `transport.go:179:26` | CONDITIONALS_NEGATION | equivalent | raft ignores ReportSnapshot when the peer is not in the snapshot state, and it leaves that state when the follower answers. A wrong report changes nothing that a test can see. |
| `wal.go:88:18` | CONDITIONALS_BOUNDARY | tuning value | a record of exactly maxRecordSize bytes; the limit is a sanity bound. |
| `wal.go:192:14` | CONDITIONALS_BOUNDARY | equivalent | idx == first: both branches truncate to ents[:0]. |
| `wal.go:212:14` | CONDITIONALS_BOUNDARY | equivalent | last == snapIndex: the default branch keeps ents[snapIndex-first+1:], which is empty. |
| `wal.go:217:15` | CONDITIONALS_BOUNDARY | equivalent | first == snapIndex+1 is caught by the case before it. |
| `wal.go:227:31` | CONDITIONALS_BOUNDARY | equivalent | commit == snapIndex: the assignment writes the same value. |
| `wal.go:230:29` | CONDITIONALS_BOUNDARY | equivalent | term == snapTerm: the assignment writes the same value. |
| `wal.go:270:29` | CONDITIONALS_NEGATION | killed 2026-12-13 | the sync flag of Save. Killed by the sync seam tests (syncFile call counts). |
| `wal.go:320:9` | CONDITIONALS_NEGATION | killed 2026-12-13 | syncDir error path. Killed by the injected dir-sync tests. wal.go rerun: 229 killed, 30 lived (the triaged boundary rows), efficacy 88.42%. |
| `node.go:300:66` | ARITHMETIC_BASE | tuning value | ReadHeaderTimeout of the peer server. |
| `node.go:301:92` | ARITHMETIC_BASE | tuning value | ReadHeaderTimeout of the client server. |
| `node.go:387:49` | CONDITIONALS_NEGATION | gap | an early return after a successful snapshot restore would skip the rest of that Ready (messages, read states). Raft resends lost messages, so the cluster tests still pass. No test checks the messages of that one Ready. |
| `node.go:488:19` | CONDITIONALS_BOUNDARY | equivalent | raft never gives an entry with index <= applied, because raft.Config.Applied is set at start. |
| `node.go:532:26` | CONDITIONALS_BOUNDARY | equivalent | json.Unmarshal of an empty context fails and the error is ignored; the result is the same zero value. |
| `node.go:564:13` | CONDITIONALS_BOUNDARY | equivalent | applied == snapIndex also fails the second condition (0 < SnapshotEvery). |
| `node.go:564:51` | CONDITIONALS_BOUNDARY | tuning value | snapshot at exactly SnapshotEvery entries or one entry later. |
| `node.go:582:30` | ARITHMETIC_BASE | tuning value | size of the log tail that is kept after a snapshot. |
| `node.go:583:13` | CONDITIONALS_BOUNDARY | tuning value | compaction boundary of the kept tail. |
| `node.go:586:14` | CONDITIONALS_BOUNDARY | tuning value | compaction boundary of the kept tail. |
| `node.go:715:50` | ARITHMETIC_BASE | tuning value | retry interval of a forwarded proposal. |
| `node.go:845:44` | ARITHMETIC_BASE | tuning value | poll interval of TransferLeader. |
| `node.go:854:47` | CONDITIONALS_BOUNDARY | tuning value | when TransferLeader asks again. |
| `node.go:854:82` | ARITHMETIC_BASE | tuning value | when TransferLeader asks again. |
| `node.go:887:38` | CONDITIONALS_BOUNDARY | equivalent | Status commit: the atomic value and the raft value are equal after each Ready, so max and min give the same value outside one Ready cycle. |
| `node.go:887:38` | CONDITIONALS_NEGATION | equivalent | Status commit: the atomic value and the raft value are equal after each Ready, so max and min give the same value outside one Ready cycle. |
| `node.go:896:71` | CONDITIONALS_BOUNDARY | equivalent | member IDs are unique, so < and <= sort the same. |
| `node.go:968:34` | CONDITIONALS_BOUNDARY | equivalent | choice between followers with the same match index; any of them is a correct target. |
| `server.go:211:12` | CONDITIONALS_NEGATION | equivalent | ServeMux always sets r.Pattern for a matched route. |
| `snapshot.go:96:12` | CONDITIONALS_BOUNDARY | equivalent | a valid snapshot file is never exactly 4 bytes (the CRC and an empty body). |
| `snapshot.go:127:34` | CONDITIONALS_BOUNDARY | equivalent | names is never empty when lastErr is set. |

### `internal/controller`

| Mutant | Type | Class | Reason |
|---|---|---|---|
| `kvcluster_controller.go:337:29` | CONDITIONALS_BOUNDARY | equivalent | two members that report the same term report the same leader. |
| `kvcluster_controller.go:349:43` | CONDITIONALS_BOUNDARY | equivalent | with 0 members there is no quorum in both versions. |
| `kvcluster_controller.go:378:23` | CONDITIONALS_BOUNDARY | equivalent | the CRD sets a minimum of 3 replicas, so the boundary value cannot occur. |

### `internal/e2e`

| Mutant | Type | Class | Reason |
|---|---|---|---|
| `cluster.go:140:30` | CONDITIONALS_BOUNDARY | equivalent | two members that report the same term report the same leader. |
| `cluster.go:253:17` | ARITHMETIC_BASE | tuning value | poll interval of WaitLeader. |
| `cluster.go:276:32` | CONDITIONALS_NEGATION | gap, test added after the run | `TestWaitServingKeepsCause` (added after run 4) kills it; checked by hand. |
| `cluster.go:293:25` | ARITHMETIC_BASE | tuning value | poll interval of WaitServing. |
| `probe.go:102:59` | CONDITIONALS_BOUNDARY | equivalent | sort order of events with the same call time. |
| `probe.go:122:22` | CONDITIONALS_BOUNDARY | equivalent | two probes with the same return time give the same result. |
| `probe.go:138:56` | CONDITIONALS_BOUNDARY | equivalent | sort order of equal return times. |
| `probe.go:181:48` | ARITHMETIC_BASE | tuning value | read-back timeout (5 s). |
| `probe.go:194:21` | ARITHMETIC_BASE | tuning value | pause between read-back retries. |
| `workload.go:63:6` | INCREMENT_DECREMENT | equivalent | seq-- also gives unique values per client. |
| `workload.go:71:10` | CONDITIONALS_BOUNDARY | tuning value | operation mix (get share). |
| `workload.go:77:11` | CONDITIONALS_NEGATION | tuning value | a get that does not update the last seen value only lowers the cas success rate. The history stays correct and porcupine checks it. |
| `workload.go:80:10` | CONDITIONALS_BOUNDARY | tuning value | operation mix (put share). |
| `workload.go:80:10` | CONDITIONALS_NEGATION | tuning value | operation mix (put share). |
| `workload.go:109:21` | CONDITIONALS_BOUNDARY | equivalent | a pause of 0 returns at once. |

The two "gap, not testable here" survivors and the fsync of the snapshot
files need a file layer that can drop writes that were not synced. The
simulated disk of 2026-12-27 is that layer.

The line numbers are those of the commit in the table. Commit e27e5a1
(after run 4) adds 6 lines to `internal/kv/node.go` near line 237, so the
`node.go` lines after 237 are 6 higher in the final code.

