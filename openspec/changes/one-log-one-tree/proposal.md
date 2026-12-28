# Proposal

## Why

The present store keeps all data in memory, and one loop waits for each disk sync. Measured on one machine with 3 members and real syncs (`bench/results`):

| | keel now | etcd 3.7 |
|---|---|---|
| Writes with 1 client, p50 | 11.9 ms | 3.6 ms |
| Writes with 256 clients | 2,300/s | 6,270/s |
| Linearizable reads with 256 clients | 4,133/s | 27,583/s |
| Largest data | memory | disk (quota 8 GiB) |

A profile shows the cause. The loop does one thing at a time: save, sync, send, apply. A read waits for the sync of a write that it has nothing to do with. Memory, the time of a restart and the size of each snapshot grow with the data.

No local repair changes this, so this change replaces the core.

## What Changes

1. **One log, one tree.** The raft log is also the write-ahead log of a log-structured merge tree. There are no snapshot files and there is no second log. Data can be larger than memory.
2. **Nothing waits for the disk except the answer that depends on it.** The log syncs in its own goroutine. The leader sends entries to the followers while it writes them itself. All reads that wait share one leadership check.
3. **Fast failover for a dead process.** A closed port is a hint. The others then start the pre-vote at once and not after the election timeout.
4. **Deterministic simulation as the base.** All rules of a member are in one struct without goroutines, clocks or files. A test runs thousands of clusters with crashes, power loss and lost messages, and each run can be repeated exactly.
5. **A raft id is used one time.** The operator finds members by address. New members start without a vote.
6. **API additions.** Delete, range read, raw bytes, learners. All old calls stay.

**BREAKING**: data directories of older versions are refused, and there is no migration. The flag `--snapshot-every` is gone.

## Capabilities

### New Capabilities
- `replicated-store`: what a client can rely on
- `storage-engine`: how a member keeps its data on disk
- `membership`: how members come, go and get replaced

### Modified Capabilities
- `durable-log`: the state is a set of table files that the log names, and not a snapshot file

## Impact

- New packages `internal/lsm` and `internal/store`. `internal/kv` goes away.
- `internal/controller` and `internal/kvclient` change with the membership rules. The custom resource does not change.
- Left out, because the gain cannot be shown on one machine or costs a promise: many raft groups, leader leases, follower reads, transactions, watches, compression.
