# Design

## Context

- The log of the present version is one file. Each save appends and calls fsync, so each sync also commits a new file size to the ext4 journal. A snapshot writes the complete map and rewrites the log.
- When a file grows, a record cannot tell a torn write from damage. So a repair must change the layout of the log.

Measured on the benchmark machine (Ryzen 7 4800H, Samsung 990 PRO, ext4, `bench/load -probe`), one 4 KiB write plus sync, median:

| Way to write | 1 file | 3 files at once |
|---|---|---|
| append + fsync (keel now) | 5.7 ms | 10.6 ms |
| fallocate, overwrite + fdatasync (etcd) | 5.6 ms | 10.4 ms |
| zero-filled, overwrite + fdatasync | 1.5 ms | 2.5 ms |
| zero-filled, `O_DIRECT` + fdatasync | 1.5 ms | 2.4 ms |
| zero-filled, `O_DIRECT` + `O_DSYNC` | 3.9 ms | 3.9 ms |

fallocate does not help on ext4 when each write starts a new 4 KiB block. The first write to a reserved block changes it from "unwritten" to "written", and this needs a journal commit too.

## Goals / Non-Goals

**Goals**
- No silent loss of confirmed state, shown by fault injection at each disk operation.
- A cheaper sync with the same promise.

**Non-Goals**
- The raft loop, the peer protocol and the client API do not change here. The loop still waits for each sync and writes snapshots itself.
- Reading data directories of the old version. The start fails with a clear error if it finds one.

## Decisions

### 1. Log: zero-filled segments, one frame for each sync

- A segment is a file `wal-<number>.seg` of 16 MiB. It is filled with zeros, synced and entered in the directory before its first use. The next one is prepared in the background, and is made larger if one frame needs more room.
- Everything that one sync covers is one **frame**: a header (`magic, length, sequence number, count of zero sectors, header CRC, body CRC`), then the newest HardState (term, vote, commit index), then the saves in the order in which raft made them, then padding of 0xFF. A frame starts at a 4 KiB boundary, so a write never touches a block that holds confirmed data.
- There is one write and one `fdatasync` at a time. Frame *n+1* is written only after frame *n* is synced. **So a good frame n+1 proves that frame n was on the disk.** This rule separates a torn write from damage (the idea of the persist record in [Protocol-Aware Recovery](https://www.usenix.org/conference/fast18/presentation/alagappan)).
- Recovery reads the frames in order. When the rest of a segment has no good frame *n* and the next segment starts with it, recovery goes on there. Otherwise this place is the end of the log, and recovery looks at everything behind it:
  1. A good frame header exists behind it: damage, refuse.
  2. All bytes are zero: clean end.
  3. The rest is the last write. It is torn if at least one of its sectors was never written: the header sector is zero, or more sectors are zero than the header says. If all sectors were written and a CRC is wrong: damage, refuse. A sector is 512 bytes. A disk writes one sector completely or not at all.
- A torn frame is overwritten with zeros and synced, and the log goes on at the same place. So the frames always form one chain with no exceptions, and a start needs no new file. The start syncs the last segment before it uses what it read, because after a process crash the last frame can be readable but not synced.
- A frame is atomic. So a commit index can never be combined with entries of another save.
- The replay does with the saves what raft did: it appends entries (a new entry replaces all entries from its index on), and it applies **marks**. A mark says that a snapshot file is complete. A mark for a snapshot of its own state drops the entries up to its index, and the term must match. A mark for a snapshot from the leader drops *all* entries before it, because they can be from a leader that lost.
- After the replay, the commit index is at least the index of the newest mark. A commit index above the last entry means that something confirmed is missing: refuse.
- Any write, sync, rename or directory sync error makes the log refuse all later calls, and the process stops. Recovery reads with `O_DIRECT` if the file system has it, so it does not trust pages that the kernel marked clean after a failed sync ([Can Applications Recover from fsync Failures?](https://www.usenix.org/conference/atc20/presentation/rebello)).
- A full disk stops the preparation of a segment, never a write into one. When the present segment is full too, the log waits for room. Nothing is lost.

*Alternatives:* reuse of old segments (saves the zero fill, but then "never written" is not visible); `O_DSYNC` (slower on this disk); a ready storage engine such as Pebble (hides the part that this project wants to show).

*Limit that stays:* if the disk loses a complete sector of the very last frame after it reported the sync, one member cannot tell this from a torn write. The paper proves that no local rule can.

### 2. Snapshots: one file that counts only with a mark

- The file is a stream of blocks with a CRC each and an end block with the number of keys. It is synced, renamed, and the directory is synced. Then the log gets the mark. A file without a mark does not count and is deleted at the next start.
- After the mark is durable, the older snapshot goes. Log segments go too, the oldest first with a directory sync after each, as long as the segment is older than the one with the mark and all its entries are covered. Nothing is rewritten.
- A damaged snapshot stops the start with an error that names the file. The member then gets its state from the others (remove the member, delete its volume, add it again). One copy for each member and one clear rule is simpler than a second local copy with its own recovery path.
- The next snapshot starts when `--snapshot-every` entries were applied **and** the log since the last one is at least as large as that snapshot (Raft thesis 5.1.3). This keeps the extra writes below about two times the client data for any data size.
- To a follower the leader streams the file in one POST. The follower checks it completely, syncs it, gives the message to raft and only then answers. The leader reports the result to raft (`ReportSnapshot`), so a broken transfer is tried again.

### 3. Which sync, and why the promise is the same

- `fdatasync` makes the data durable, and the metadata that is needed to read it. A frame changes no metadata: the segment has its size, its blocks are written (zeros, not only reserved), and its name is in the directory. All of that is made durable with `fsync` on the file and on the directory before the first frame.
- A stale tail cannot be read as a frame: a segment is a new file full of zeros and is never used again. The next frame must also have the next number.
- The tests use a disk that drops unsynced writes. A killed process proves less, because its writes stay in the page cache.

### 4. Two small repairs

- The graceful stop tries the voters that answered the last message first, each for one election timeout.
- The operator may remove the highest member although it is not healthy, if the wanted size is lower and all other members are healthy.

## Risks / Trade-offs

- [More disk: 4 KiB for the smallest frame, 16 MiB segments] → accepted.
- [Zero filling writes the log volume twice] → it is sequential and in the background.
- [Refusing to start costs availability when damage is found] → a majority still serves. Wrong data is worse than one member less.
- [A flipped bit in the first sector after the last frame refuses the start although nothing is lost] → accepted, it is on the safe side.
- [The disk model is a model] → no real power cut was tested, and the README says so.
