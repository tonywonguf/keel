# Proposal

## Why

The log of the present version can lose confirmed data without an error. These tests fail on commit 580419f:

| Fault | Result now |
|---|---|
| Flip each single bit of a synced log with 10 entries | 369 of 2,960 flips (12%) lose confirmed entries, and the start reports success |
| Power loss in the middle of a save that replaces an entry | the commit index covers an entry that was never committed |
| Damage in the newest snapshot file | start on an older state with no error, or no start at all although a second snapshot is kept |
| Crash between a received snapshot and the new log | the member cannot start again after its next write, and an old vote counts for a new term |
| Zeros at the end of the log, which a file system can leave | the start fails |
| Snapshot over 64 MiB | a lagging follower never gets it |
| Dead follower with a complete log during a graceful stop | leadership goes to nobody for 3 s |
| Two processes on one data directory (new pod next to the old container) | the log gets a hole of zeros, and the member cannot start again |
| Scale from 3 to 5 with a pod that never starts | 4 voters with one dead, and no way back |

## What Changes

1. **Log.** Zero-filled segments, one checksummed frame for each sync, and a rule that separates a torn write from damage. A sync is about 4 times faster on ext4. **BREAKING**: data directories of the old version are refused.
2. **Snapshots.** A checksummed stream that counts only after a mark in the log, and a streamed transfer of any size with a reported result.
3. **Graceful stop and scale-up.** The leader hands over to a live member. A scale-up that cannot finish can be taken back.

## Capabilities

### New Capabilities
- `durable-log`: what a member keeps on disk and how it recovers

### Modified Capabilities
None. The repo had no specs.

## Impact

- New packages `internal/disk` (real and simulated disk) and `internal/wal`. `internal/kv` uses them. One rule changes in `internal/controller`.
- New: `bench/load`, a separate Go module that measures keel and etcd in the same way, and the first baseline.
