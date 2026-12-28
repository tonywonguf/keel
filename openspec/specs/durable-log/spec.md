# durable-log Specification

## Purpose

What one member keeps on its disk, what it may say after a crash, and what it does when the disk gives back something else than what was written.

## Requirements

### Requirement: Confirmed state survives a power loss
A member SHALL NOT confirm a log entry, a vote or a term to another member before that state is on stable storage. After a power loss that drops every write that was not synced, a restart SHALL return every confirmed entry, vote and term.

#### Scenario: Power loss at any point
- **WHEN** power is lost before, during or after any single disk operation of a member
- **THEN** the member starts again with every entry, vote and term that it confirmed before the loss

#### Scenario: New files
- **WHEN** power is lost just after the first write of a new data directory or a new log file is confirmed
- **THEN** the file and the write are there after the restart

### Requirement: Damage is never taken for a torn write
A write that was cut short by a crash SHALL be dropped. Damage to confirmed data SHALL stop the start with an error that names the file and the offset. A member SHALL NOT start with less than its confirmed state and stay silent about it.

#### Scenario: One flipped bit
- **WHEN** any single bit of the used part of the log is flipped
- **THEN** the start either returns the complete confirmed state or fails with an error

#### Scenario: Damage before the last write
- **WHEN** a block that is not part of the last write is damaged, zeroed or missing
- **THEN** the start fails, because a later write proves that this block was confirmed

#### Scenario: Torn last write
- **WHEN** only a part of the sectors of the last write reached the disk
- **THEN** that write is dropped as one unit, the start succeeds, and no part of that write is visible

### Requirement: Entries and commit index change together
A restart SHALL NOT combine a commit index with log entries from another write.

#### Scenario: Replaced entry
- **WHEN** a write replaces an uncommitted entry and raises the commit index over it, and the write is torn
- **THEN** after the restart the commit index does not cover the old entry

### Requirement: A snapshot counts only when the log says so
A member SHALL use the snapshot that the newest mark in its log names, and SHALL NOT start from another one. After a restart the commit index SHALL be at least the index of that snapshot. If the file is missing or damaged, the start SHALL fail with an error that names the file.

#### Scenario: Damaged snapshot
- **WHEN** the snapshot file of the newest mark is damaged or missing
- **THEN** the start fails, and the member does not serve an older state

#### Scenario: Crash before the mark
- **WHEN** power is lost after a snapshot file is complete and before its mark is synced
- **THEN** the member starts from the older snapshot and its log, with nothing lost

#### Scenario: Snapshot from the leader replaces entries of a lost term
- **WHEN** a member has uncommitted entries of an old leader, installs a snapshot from the new leader that ends before or inside them, and restarts
- **THEN** none of the old entries is in its log

### Requirement: A failed sync is final
After a failed write or sync a member SHALL confirm nothing more and SHALL stop. The next start SHALL trust only what it reads from the disk, not from the page cache.

#### Scenario: Sync fails once
- **WHEN** one sync fails and the next one would succeed
- **THEN** no write after the failure is confirmed, and the restart recovers only state that is on the disk

### Requirement: A snapshot is checked before it is used
A member SHALL check a received snapshot completely before raft or the disk state depends on it. The size of a snapshot SHALL NOT be limited by the size of one message.

#### Scenario: Damaged transfer
- **WHEN** a snapshot arrives with a wrong checksum or stops early
- **THEN** the member keeps its state and can still restart, and the leader sends the snapshot again

#### Scenario: Large snapshot
- **WHEN** the snapshot is larger than 64 MiB
- **THEN** a lagging follower installs it

### Requirement: One process for each data directory
A process SHALL take a lock on its data directory before it reads or writes anything there, and SHALL keep the lock until it ends. A second process SHALL wait for the lock and SHALL NOT serve, vote or write before it has the lock.

#### Scenario: New pod next to the old container
- **WHEN** Kubernetes starts the new pod of a member while the old container of the same member still runs on the same volume
- **THEN** the new process waits until the old one has ended, and then starts with everything that the old one confirmed
