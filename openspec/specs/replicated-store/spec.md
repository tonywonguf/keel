# replicated-store Specification

## Purpose

What a client of keel can rely on while members crash, lose power or lose their network.

## Requirements

### Requirement: Reads and writes are linearizable
Each write, delete, read and range read SHALL appear to happen at one point in time between its start and its answer. A member that does not lead SHALL give the same promise.

#### Scenario: Read after a confirmed write
- **WHEN** a write is confirmed and a later read of the same key goes to any member
- **THEN** the read returns this value or a newer one

#### Scenario: Old leader without a majority
- **WHEN** a leader is cut off from the majority and a client asks it for a key
- **THEN** it does not answer with a value

#### Scenario: One member after a restart
- **WHEN** the only member of a cluster starts again and a read comes before it has applied an entry of its new term
- **THEN** the read waits, because the commit index on the disk can be older than the last confirmed write

### Requirement: A confirmed write is never lost
The store SHALL confirm a write only when a majority of the voters has it on stable storage. It SHALL keep the write when any members crash or lose power, as long as the disks keep what they reported as synced.

#### Scenario: All members lose power at once
- **WHEN** the power of all members is cut at any point and they start again
- **THEN** every confirmed write is there

### Requirement: An unknown result is said
When the store cannot know if a write happened, it SHALL answer with an error that is different from a refusal. A refused write SHALL never happen later.

#### Scenario: Leader dies during a write
- **WHEN** the leader stops after it sent an entry and before the client has an answer
- **THEN** the client gets a connection error or a timeout, and never a refusal

#### Scenario: Write at a follower while the leader dies
- **WHEN** a member sent a write to a leader that died, and the write is not in the log of the new leader
- **THEN** the member proposes it again in the new term, it happens one time, and the client gets its answer without a timeout

#### Scenario: Too much work
- **WHEN** the leader has no room in its log or in memory
- **THEN** its own writes wait, and at their time limit the store refuses them with status 503, and they never happen

### Requirement: A dead leader process is replaced without the election timeout
When the process of the leader ends and its machine still answers, the other members SHALL start an election at once. The pre-vote and the quorum check SHALL stay in force.

#### Scenario: Leader process killed
- **WHEN** the port of the leader refuses connections and its streams are closed
- **THEN** a new leader takes writes in less than half of the election timeout

#### Scenario: Split vote after the hint
- **WHEN** two members ask for votes at the same moment, or one asks before the other has the hint
- **THEN** they ask again one after the other, and a leader exists within 3 ticks

#### Scenario: False hint
- **WHEN** the port of a living leader is closed for a time below the election timeout, packets are lost, or a disk is slow
- **THEN** the leader and the term stay the same

### Requirement: Range read
The store SHALL return the keys of a range in order, all from one point in time, with a limit and the place where the next page starts.

#### Scenario: Pages
- **WHEN** a range has more keys than the limit
- **THEN** the answer names the first key of the next page
