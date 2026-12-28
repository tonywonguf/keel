# Tasks

- [x] 1.1 `bench/load` measures keel and etcd with the same clients, disk and defaults; verify: `bench/results/2026-12-27-baseline`
- [x] 1.2 File layer with a simulated disk (power loss keeps any subset of unsynced sectors and names, sync errors, full disk, damage); verify: tests of the disk itself
- [x] 1.3 Segmented log with frames and the recovery rule; verify: every bit flipped, every sector zeroed, power loss at every disk operation, sync error at every sync
- [x] 1.4 Snapshot files with block checksums and marks in the log, streamed transfer; verify: power loss at every operation, a snapshot over 64 MiB, damaged files
- [x] 1.5 Membership state after a restore is the state of the snapshot; verify: `TestRestoreForgetsOldRemovals`
- [x] 1.6 Graceful stop with a dead follower, and the way back from a scale-up; verify: `TestShutdownWithDeadFollower`, `TestScaleUpCanBeTakenBack`
- [x] 1.7 Mutation run on the changed files; verify: `docs/mutation.md`
- [x] 1.8 Lock on the data directory; verify: `TestOneProcessForEachDataDir` (two real processes), `TestLock`
- [x] 1.9 End-to-end test on kind with crashes, kills, partitions and an upgrade; verify: `bench/results/e2e-github-2026-12-28`
