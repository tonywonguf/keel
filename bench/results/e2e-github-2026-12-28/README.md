# End-to-end runs on GitHub, 2026-12-28

Hosted runners (4 CPUs, 16 GB, kind with 1 control plane and 3 workers). GitHub
gives each run another machine, so the CPU model is in `env.txt`. Command:
`gh workflow run e2e.yml --ref BRANCH -f kills=100 -f partitions=20`.

| Folder | Code | Result |
|---|---|---|
| `before` | 580419f, the version before the repair | The member kv-1 does not start again after the first crash: `corrupt wal: bad record length 0`. The two short runs of the same code failed in the same way in crash 3 and crash 4. |
| `durable-log` | bc404cf, with the new log and the lock | 100 pod kills, 100 crashes, 20 partitions, scale and upgrade: no failure, 0 of 70,852 acknowledged writes lost, all histories linearizable. |

There was one more long run of the new log, at fc18d55. It lost nothing too (0
of 68,847), but 2 of its 100 crash rounds ended with "no new leader after 30s".
That was a mistake of the driver: Kubernetes started the crashed process again
at once, it became the leader in the next term, and the driver did not count
it. Writes went on after 1.2 s and 1.4 s. The driver counts it now.

The recorded histories (18 MB for each run) are not in the repository. They are
artifacts of the runs, which GitHub keeps for 90 days.
