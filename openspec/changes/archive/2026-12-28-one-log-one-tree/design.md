# Design

## Context: what the hardware allows

Measured on the benchmark machine (Ryzen 7 4800H, Samsung 990 PRO, ext4):

| What | Cost |
|---|---|
| Sync of 4 to 128 KiB into a zero-filled file | 1.5 ms alone, 2.5 ms when 3 members share the disk |
| Round trip on loopback | 0.05 ms |
| HTTP and JSON for one request, client and server | 0.13 ms of CPU |
| Random read of 16 KiB from the disk | 0.1 ms |
| Memory for one key in a map or a skip list, without the value | 100 bytes |

A write needs one sync on a majority and one round trip. All writes that wait can share both. So with many clients the CPU is the limit, and with one client it is the disk. A linearizable read needs one round trip and no disk write.

## Three designs

**A. One log, one tree (chosen).** The raft log is the write-ahead log of a merge tree. A flush of the memory table is also the compaction of the raft log.

**B. The log is the database.** Values stay in the log segments. Memory holds the place of each key (Bitcask, WiscKey). It writes each value only 2 to 4 times. It lost: each key needs 100 bytes of memory, so with values of 256 bytes the data can be only 3 times larger than memory. A start must load all keys.

**C. Many raft groups over a ready engine.** The way of TiKV and CockroachDB, with Pebble as the engine. It lost: the gain is more machines, and it cannot be shown here. It needs splits, routing and placement, which are more code than the rest of keel.

*The old way, a map with snapshots,* is the smallest design. It lost because memory, restart time and snapshot size all grow with the data.

*Pebble inside A* would be less code. It lost for two reasons. It has its own log, so each write needs two syncs, or a manual tie between its state and the raft log. And it owns its goroutines, so the simulation cannot control it. A product with a team should take Pebble.

## What stays from the old version, and why

- **The etcd raft library.** It does no I/O and has no threads, so the simulation controls it completely. It is the most used raft code. An own raft would add the largest risk and no new idea.
- **ReadIndex and not leases.** A lease saves one round trip, but then the promise depends on clocks.
- **HTTP and JSON.** The limit is above the target, and `curl` works. Raw bytes are possible for values that are not text.
- **The operator.** Kubernetes does not know who leads and who is behind.

## Decisions

### 1. One write

1. The loop takes all writes that wait and proposes them together.
2. Raft gives messages for the followers and a save for the log at the same time. Both start at once.
3. The log goroutine writes all saves that wait as one frame, with one sync. Each follower does the same.
4. When a majority has the entry, the loop puts key, raft index and value into the memory table and answers.

Etcd raft applies an entry only when the own disk has it too. So a slow disk of the leader makes writes slow, but it does not stop heartbeats.

### 2. One read

The read joins the next leadership check. When the member has applied the index of the check, the loop gives the handler a view: two memory tables and a list of files. Nothing in a view changes. So the handler reads the disk without the loop.

### 3. Flush and merge

1. At 64 MiB the memory table is closed and a new one starts.
2. A job writes the old one as a sorted file and syncs it.
3. The manifest goes into the raft log as a mark: index, term, members, and the names of all files.
4. When the mark is on the disk, the files count and the log before the index is deleted.

A merge ends with the same mark. So flush, merge and log compaction are one atomic step each, and the log is the only file that ever changes. One flush and one merge can run at the same time, because a merge of level 0 takes seconds and the next table in memory can be full before its end. Their marks go into the log one after the other, and each list of files starts from the one before.

**The log has the first right to the disk.** The disk answers its syncs in order. So a job that syncs a large file holds up the log. Each large file, a new segment too, is synced in steps of 512 KiB. A flush or merge that is in no hurry also rests after each step as long as its sync took. Before, a segment had one sync of 16 MiB. With 256 clients on a GitHub runner the p99 of a write went from 69 to 23 ms by this one change. The loop itself does not wait for the disk, except to read the old value of a compare-and-swap: a goroutine deletes the old files.

**A write pays for the merges that it causes.** Each byte is written again up to 20 times by merges. So clients can write faster than the merges can follow. The first version of this design stopped all writes at 12 tables in level 0. Level 0 also went before all other levels, so level 1 grew without a limit, and each merge into it became longer. In the benchmark with 4 GB of data no write ended for more than 20 s, and one restart took 151 s. Now there are two rules:

1. The deepest level that is over its limit is merged first. A merge of level 0 takes only its 4 oldest tables. So each merge goes into a level with room, and its size has a limit.
2. A tree knows its debt: the tables of level 0, and what the other levels have over their limits, counted in memory tables. Up to 8 is normal. From there each table more halves the rate of writes that the leader takes. The followers send their debt with each answer to a heartbeat. The leader counts its own debt and the one that no more than a minority is above. So one slow follower slows nobody.

The rate then settles where the merges keep up. A model with the real member and tree and a slow disk runs 50 minutes of overload in 2 seconds. Before, its longest pause was 31 s, and the pauses became longer. Now it is below 1 s, and the rate is 30 percent higher. RocksDB has the same brake with fixed steps, and bLSM gave the idea that a write must pay early.

In a first try each follower braked itself and held its acks back. That was wrong: a follower that had to catch up after a restart did this at the slow pace too.

### 4. A follower that is far behind

The leader sends the files of its newest mark as they are. The follower checks each block, syncs the files, and then its log gets a mark that replaces everything. The files go over their own connection.

### 5. Rules that the simulation forced

Each of these was a fault in a first version of this design.

1. **A member is silent in a term that its disk does not have.** With asynchronous storage, etcd raft sends a request for votes before the own vote is durable. The candidate can win with two other votes, lose power, and win the same term again with other entries. Seed 7552 of 10,200 found this.
2. **A raft id is used one time.** A member that missed the removal and the new start of an id can elect a leader that lacks confirmed writes.
3. **A new member causes a flush**, because raft refuses a state that does not contain the receiver.
4. **Copied tables keep their order of age**, or an old value hides a new one.
5. **A leader that is full takes no new writes**: no room in the log or in memory.
6. **The only member of a cluster waits with its reads** until it has applied an entry of its new term. The commit index on its disk can be older than the last confirmed write. Raft lets the reads of a new leader wait, but not in a group of one. A test with two real processes found it by chance, then the simulation got clusters of one member.

**What the simulation cannot see.** It runs all members in one goroutine, so it cannot find a fault between goroutines. The memory table had two of them. A new node was linked at its top level first, and a read took the next node again after its last comparison. In both cases a read that ran at the same time as a write could answer "no such key" for a key that was there. The race detector is silent, because all pointers are atomic. The history check of a Kubernetes run found it: one read of 77,000 answered "no such key" while a write of the same key ran. The rule now is: link from the lowest level up, and return the node that was compared. A test with a real reader and a real writer finds each fault in 30 of 30 runs. A second test runs 64 clients at full speed on 3 members and checks about 600,000 operations in 5 s. It finds the old fault in 8 of 8 runs.

### 6. The hint of a dead leader

A follower gets the hint when the port of the leader refuses a connection and the leader has no open stream to the follower. It then forgets the leader and starts the pre-vote, the first follower at once and each other one a tick later. Without a leader they go around again, because votes can be split and a member without the hint refuses (4 of 400 crashes needed 0.9 to 1.8 s before this repair). The pre-vote and the quorum check stay. So a wrong hint of one member changes nothing: the others still hear the leader and refuse. A machine that is dead or cut off sends no refusal, and then the election timeout counts as before.

**The writes that were with the dead leader** are proposed again. The first entry of a new term shows which ones: a write of an older term can only be in an entry of that term, and all of these come before. So a write that is not there yet can never happen, and a second proposal is safe. For this, the message with a write carries its term, and only the leader of that term may take it. Before, such a write waited for its timeout of 5 s, and the client did not know the outcome. A change of the members is refused and not proposed again, because the caller must decide with the present members (seed 1600977: a late removal made a group too small). One case stays unknown: the member got the files of a state from the leader, and they do not say which writes are in them.

### 7. Membership

- `POST /members/add` without an id gives the next id that was never used.
- A removal is final. All members keep the list of removed ids in the manifest.
- A new pod knows its address. It asks the members for its id and stores the answer in its volume.
- The operator adds a member without a vote, waits until it has caught up, and then gives it the vote.

## Risks / Trade-offs

- [The tree is about 1,100 lines of own code] → it is compared with a map after each step, with crashes at each disk operation, and with every bit of a file flipped.
- [Merges use the disk of the log] → measured in a long run with a fixed rate, in the README.
- [A read of an old key can touch several files] → Bloom filters.
- [A member that loses its disk cannot come back with its id] → remove it and add a new one.
- [The simulation is a model] → the same rules also run in real processes with power loss, and in Kubernetes with killed pods. No real power cut was tested.
