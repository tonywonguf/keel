# One log, one tree: results of 2026-12-28

keel after the redesign ("new", commit 19ba082), keel before it ("old", commit
580419f), and etcd 3.7.5 (the official binary). They ran in turns on the same
machine with the same load tool.

| Folder | What | Machine |
|---|---|---|
| `main-1`, `main-2`, `main-3` | 1 to 256 clients, 3 and 5 members, and 1,000 writes per second. 5 rounds. | GitHub runners |
| `laptop` | The same on a machine with a real disk. 5 rounds. | AMD Ryzen 7 4800H, 15 GB memory, Samsung SSD 990 PRO, ext4, Linux 6.12 |
| `main-earlier` | The same for commit fda9871, on a runner with a slow disk. | GitHub runner |
| `steady` | 3,000 writes of 1 KiB per second for 5 minutes. 5 rounds. | GitHub runner |
| `steady-earlier` | The same for commit fda9871. | GitHub runner |
| `large-1` to `large-4` | 4 GB of data for each member, with 512 MB of memory. 25 rounds. | GitHub runners |
| `large-etcd-2g` | The same for etcd, with 2 GB of memory. | GitHub runner |
| `syncs` | Number of sync calls of all members (ptrace). 3 rounds. | GitHub runner |
| `crosscheck` | etcd measured with its own benchmark tool and with `bench/load`. 3 rounds. | GitHub runner |
| `simulation.txt` | What happened in 10,000 simulated clusters. | GitHub runner |

Each folder has the raw data (one JSON line for each point), a report with the
medians and the range, and `machine.txt` with the commit, the CPU and the time
of one sync.

## Commands

In a fork:

    gh workflow run bench.yml -f "parts=main rate" -f rounds=5
    gh workflow run bench.yml -f parts=steady -f rounds=5 -f "systems=new etcd"
    gh workflow run bench.yml -f parts=large -f rounds=5 -f systems=new
    gh workflow run bench.yml -f parts=large -f rounds=1 -f systems=etcd -f memory=2G
    gh workflow run bench.yml -f parts=syncs -f rounds=3
    gh workflow run bench.yml -f parts=crosscheck -f rounds=3

On your own machine, use `bench/compare.sh`. On the laptop:

    for s in old=keel-kv-old new=keel-kv-new etcd=etcd; do
      taskset -c 0,2,4,6,8,10 bench/compare.sh main /data out $s
    done


## How to read them

- Compare only numbers of one run. GitHub gives each run another machine with 4
  CPUs and a virtual disk.
- The members and the load tool share the CPUs, and all members write to the same
  disk. With 64 clients or more, the CPUs are the limit.
- `bench/load` measures a point again when other programs used the CPUs, when the
  disk stopped for a long time, or when a CPU quota stopped the cluster. Such a
  line has `discarded` with the reason. The reports do not count it.
- The README shows `main-1`. The rule was written down before the runs: the run
  in the middle, by the writes with 256 clients of the new version.
- etcd runs with its default values and a quota of 8 GiB. `crosscheck` also has
  "etcd-tuned", with larger batches for its backend and fewer snapshots. That made
  no difference.

## The rounds on the laptop

Other programs run on this machine too, and it limits the CPUs when they get too
hot. `bench/load` sees this limit. It then measures the point again, and it stops
the round after 6 tries. The rounds 2, 4, 6 and 9 of the main part stopped in this
way. Round 7 was stopped by hand, to add a pause before each system, so that the
CPUs get cool. The points of these five rounds are in `main-stopped-rounds.jsonl`,
and no number counts them. The rounds 1, 3, 5, 8 and 10 are complete.

The old version does not reach 1,000 writes per second with 64 clients here. It
did 847, and the writes waited for more than a second.

## Where etcd was better

- One writing client: in two of three runs etcd had the better p99, for example
  1.8 ms against 2.4 ms in `main-1`.
- `main-earlier`: on this runner one sync of 100 took more than 20 ms. With 1,000
  writes per second the p99 of etcd was 163 ms and that of keel 279 ms.
- `steady-earlier`: p99 of 18 ms for etcd and 28 ms for keel. After that, two
  changes in keel made its merges gentler. On the machine of `steady` it is 43 ms
  for etcd and 23 ms for keel.
- Bytes written: keel writes about 30 percent more to the disk than etcd (96 and
  74 MB per second in `steady`), because its merges write the data again.
- Data larger than memory: with 2 GB for each member etcd read 15,444 keys per
  second, more than keel with 512 MB. After a restart the member was not ready in
  5 minutes, two times in two tries. With 512 MB, etcd did not load the data in 5
  hours, and the run ended there.
