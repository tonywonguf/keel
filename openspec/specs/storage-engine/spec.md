# storage-engine Specification

## Purpose

How a member keeps more data than fits into memory, and what it does with damaged files.

## Requirements

### Requirement: Data can be larger than memory
A member SHALL need memory only for its memory tables, the block index and the Bloom filters. The work at a start SHALL NOT grow with the size of the values that are already in table files.

#### Scenario: Restart with much data
- **WHEN** a member with data that is many times larger than its memory limit starts again
- **THEN** it reads the newest manifest and at most two memory tables from the log, and then serves

### Requirement: A table counts only when the log names it
A flush, a merge and a copy from another member SHALL take effect in one step: the sync of a mark in the log that names all table files. A start SHALL use exactly these files and SHALL delete all other table files.

#### Scenario: Crash during a merge
- **WHEN** power is lost at any disk operation of a flush or a merge
- **THEN** the member starts with the state before or after it, with nothing lost

### Requirement: Damage is found when it is read
Each block SHALL have a checksum. A member that reads a damaged block SHALL stop with an error that names the file, and SHALL NOT give a value from it.

#### Scenario: One flipped bit
- **WHEN** any bit of a table file is flipped
- **THEN** a read of that place, a merge or a copy fails with an error

### Requirement: The newest value wins
A read SHALL return the newest version of a key at its point in time. A deleted key SHALL stay deleted after merges, restarts and copies.

#### Scenario: Delete marker
- **WHEN** a merge drops a delete marker
- **THEN** no older version of this key exists in any deeper table

### Requirement: Overload makes writes slower and does not stop them
When clients write faster than the disk can merge, the store SHALL lower the rate of writes in small steps until the merges keep up. The size of one merge SHALL have a limit that does not depend on the size of the data.

#### Scenario: More writes than the merges can follow
- **WHEN** clients write without a pause for 50 minutes, faster than the disks of a majority can merge
- **THEN** there is never a second without a confirmed write

#### Scenario: One slow member
- **WHEN** the merges of a minority of the members are behind
- **THEN** the rate of writes stays the same

### Requirement: Reads do not stop raft
A read from the disk SHALL run outside of the raft loop, on files that stay readable until the read ends.

#### Scenario: Merge during a long range read
- **WHEN** a merge replaces files that a range read still uses
- **THEN** the range read returns the state of its start, and the files are deleted after it

#### Scenario: Read beside a write of the same key
- **WHEN** a read runs at the same moment as a write of this key or of a key next to it
- **THEN** the read finds the version that was there at its start
