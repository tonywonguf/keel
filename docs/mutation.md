# Mutation testing

A tool changes one operator or one condition in the code and runs the tests.
If all tests still pass, the change "lived", and a person decides why. Tool:
[gremlins](https://github.com/go-gremlins/gremlins) v0.10.2, on GitHub runners:

```sh
gh workflow run mutation.yml --ref BRANCH -f package=./internal/wal
```

Efficacy is killed / (killed + lived). The gate is 80 percent for each package,
and each survivor needs a class: equivalent (no test can see a difference),
tuning value (a time, a size or a limit: another value is also correct), or gap.
"Stopped" means that the test run took too long with the change, for example
because a loop did not end. These count in no column of the efficacy.

## Results of 2026-12-28

| Code | Killed | Lived | Stopped | Efficacy |
|---|---:|---:|---:|---:|
| `internal/disk` | 69 | 16 | 2 | 81.2% |
| `internal/wal` | 173 | 9 | 6 | 95.1% |
| `internal/lsm`: `table.go`, `tree.go` | 212 | 18 | 11 | 92.2% |
| `internal/lsm`: `memtable.go` | 29 | 3 | 1 | 90.6% |
| `internal/store`: `member.go` | 149 | 13 | 28 | 92.0% |
| `internal/store`: all other files | 199 | 27 | 6 | 88.1% |
| `internal/controller` | 145 | 3 | 0 | 98.0% |
| `internal/e2e` | 88 | 17 | 0 | 83.8% |
| `internal/kvclient` | 12 | 0 | 0 | 100% |

`internal/history` did not change since the run of 2026-12-10 (100%).

The table and the line numbers below are for commit f8d466b. The changes after
it had their own runs, which mutate only the changed lines
(`-f diff=f8d466b36a753ec799274c8c3f5ed047d8bca1b3`), at commit 19ba082:

| Changed lines of | Killed | Lived | Stopped | Efficacy |
|---|---:|---:|---:|---:|
| `internal/disk` | 12 | 0 | 5 | 100% |
| `internal/lsm` | 37 | 4 | 1 | 90.2% |
| `internal/store` | 61 | 6 | 2 | 91.0% |

A mutation run has a limit: it changes one line, and so it finds only what a
wrong line does to tests that exist. It did not find the fault between a reader
and a writer in the memory table, because no test had both at the same time.

## What the survivors led to

- `internal/store`: tests for the size limit of one proposal
  (`TestProposalHasALimit`), for the limit of "caught up" and the order of the
  successors (`TestWhoIsBehind`), for the order in the status
  (`TestStatusIsInOrder`), and for the exact counts of leaders and successful
  writes in the metrics (`TestHandlers`). Each one kills its mutants.
- `internal/wal`: a table of all reasons to refuse a log. It found a real
  mistake: an empty oldest segment in front of other segments was accepted.
- `internal/e2e`: a follower that names the right leader in an old term is not
  healthy (`TestLeaderAndHealthy`).

## Survivors

### `internal/disk`

| Lines | Class | Reason |
|---|---|---|
| `sim.go` 234, 293, 294, 354, 361, 387 | equivalent | Size of a buffer that grows anyway, and the coin that decides if a sector stays after a power loss. |
| `sim.go` 313 | tuning value | How the simulated disk counts its free space. Another count makes the disk full at another time. |
| `os_linux.go` 47, 49, 53, 56 | gap, not testable here | A short read or an error with `O_DIRECT`. It needs a broken disk. |
| `os_linux.go` 66 | equivalent | Go gives buffers of this size at the start of a page already. With a wrong start the read would fail at once. |
| `os_linux.go` 81 | tuning value | Time between two tries for the lock. |
| `os.go` 81 | gap, not testable here | A folder that cannot be opened for the sync. |

### `internal/wal`

| Lines | Class | Reason |
|---|---|---|
| `frame.go` 101 (2) | equivalent | A list of zero sectors with no entries has the same bytes as no list. |
| `frame.go` 132, `open.go` 148 | equivalent | The rest of the block is empty. |
| `open.go` 107 | equivalent | The case before it handles the first segment. |
| `wal.go` 191 | tuning value | A frame of exactly the segment size. |
| `wal.go` 252, 253 | equivalent | An empty write at the end, or zeros after the end that are cut. |
| `wal.go` 267 | tuning value | A segment goes one entry earlier or later. |

### `internal/lsm`

| Lines | Class | Reason |
|---|---|---|
| `memtable.go` 17 | tuning value | Estimate of the memory for one entry. |
| `memtable.go` 48 | tuning value | Height of a node. It changes the speed and not the order. |
| `table.go` 85, 88, 111 | tuning value | Size of a block, of one write and of one step of the sync. |
| `table.go` 155, 164 | equivalent | Two checks for the same damage. The checksum finds it too. |
| `table.go` 359 | tuning value | Bits of the filter. |
| `tree.go` 220, 228, 504 | tuning value | One write more or less before a flush, a stop or a new file. |
| `tree.go` 341 | equivalent | Any value that is no index. |
| `tree.go` 427 | tuning value | Which file a merge takes next. |
| `tree.go` 459 | equivalent | One more sync of the folder. |

### `internal/store`

| Lines | Class | Reason |
|---|---|---|
| `member.go` 590 (2), 828, 847 (3), 885 | gap, closed | The three new tests above. |
| `member.go` 418 | equivalent | A second check. The files and their list were checked when they arrived. |
| `member.go` 503 | tuning value | How long the leader keeps entries for a member that does not answer. `maxCuts` is the limit in both cases. |
| `member.go` 576 | tuning value | A proposal of exactly the limit. |
| `member.go` 610 | equivalent | More members wait with their reads until they have an entry of the new term. Raft lets them wait anyway. |
| `member.go` 792 | tuning value | Time between two tries of a flush on a full disk. |
| `member.go` 831 | equivalent | Order of members with the same log. |
| `node.go` 92, 93, 101, 104, 105, 219, 220 | tuning value | Defaults and time limits. |
| `node.go` 579, 582, 589; `identity.go` 59; `link.go` 41, 42 | tuning value | Time between two tries. |
| `node.go` 456, 487; `link.go` 311; `command.go` 50 | tuning value | Exactly at a limit: a page, the lag for "ready", a message, the shortest command (which a key of 1 byte cannot reach). |
| `node.go` 255, 288 | equivalent | An empty list of saves. |
| `node.go` 262 | tuning value | Only a line in the log of the process. |
| `node.go` 395; `metrics.go` 85 | gap, closed | `TestHandlers` counts them now. |
| `node.go` 469 | equivalent | The same answer, but read outside of the loop. The race detector sees it, and this run had none. |
| `link.go` 98 | equivalent | An address is never empty for another member. |
| `link.go` 274 | tuning value | The TCP option for a lost network. The test of it needs a real network. |
| `client.go` 73 | equivalent | An answer without JSON has no error text. |

### Lines changed after f8d466b (line numbers of 19ba082)

| Lines | Class | Reason |
|---|---|---|
| `member.go` 670 | gap, closed | One round takes one message of another member (`TestFullLeaderTakesNoWrites`). |
| `member.go` 381 (2) | tuning value | A debt that a member told counts one tick longer or shorter. |
| `member.go` 683 | tuning value | A round takes one write more. |
| `member.go` 785 | equivalent | `again` looks at the term of each write itself. |
| `node.go` 297 | tuning value | Only a line in the log of the process. |
| `tree.go` 227, 234 | tuning value | One write more in memory. A limit for the last level, which no data reaches. |
| `tree.go` 451 (2) | tuning value | Which file a merge takes next. |

### `internal/controller`, `internal/e2e`

| Lines | Class | Reason |
|---|---|---|
| `kvcluster_controller.go` 37, 38, 41 | tuning value | Time limits. |
| `cluster.go` 260, 300; `probe.go` 181, 194; `workload.go` 71, 77, 80 | tuning value | Time between two tries, and the mix of operations. |
| `cluster.go` 146; `probe.go` 102, 122, 138; `workload.go` 63, 109 | equivalent | Order of equal times, or another unique number. |
| `cluster.go` 172 | gap, closed | `TestLeaderAndHealthy` tests an old term. |
| `cluster.go` 247 | equivalent | A member without an address gives no status in both cases. |
| `cluster.go` 283 | tuning value | Which of two errors the text names. |

## Older runs

The runs of 2026-12-10 and 2026-12-27 were for the code before the redesign
(`internal/kv`). The tables are in the
[older version of this file](https://github.com/tonywonguf/keel/blob/9bd6fbe/docs/mutation.md).
