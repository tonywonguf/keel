# Spec Delta

## REMOVED Requirements

### Requirement: A snapshot counts only when the log says so
**Reason**: there are no snapshot files. The capability `storage-engine` has the same rule for table files.
**Migration**: none. Data directories of older versions are refused.

### Requirement: A snapshot is checked before it is used
**Reason**: a lagging member gets table files and not a snapshot stream.
**Migration**: none.

## ADDED Requirements

### Requirement: A copy from another member is checked before it is used
A member SHALL check each block of the received table files, and SHALL sync them, before raft or its log depends on them. The size of a copy SHALL NOT be limited by the size of one message.

#### Scenario: Damaged transfer
- **WHEN** a file arrives with a wrong checksum or the stream stops early
- **THEN** the member keeps its state, deletes the new files, and the leader sends them again

#### Scenario: Entries of a lost term
- **WHEN** a member has uncommitted entries of an old leader and takes a copy from the new leader
- **THEN** none of the old entries is in its log after a restart

### Requirement: Nothing is said in a term that the disk does not have
A member SHALL send no message of a term before this term and its vote are on stable storage.

#### Scenario: Power loss of a candidate
- **WHEN** a member starts an election and loses power before its own vote is synced
- **THEN** no other member has a message of this member from that term
