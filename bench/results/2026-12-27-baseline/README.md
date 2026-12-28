# Baseline of 2026-12-27

keel at commit 580419f ("old") and etcd 3.7.5 (official binary) on the same machine, measured with `bench/load` in turns.

Machine: AMD Ryzen 7 4800H, 14 GB memory, Samsung SSD 990 PRO 1TB, ext4, Linux 6.12, Debian 13. The members and the load tool run together on 6 physical cores with one thread each (`taskset`). All members write to the same disk.

    cd bench/load && go build -o keel-load .
    run="taskset -c 0,2,4,6,8,10 ./keel-load -data DIR -warmup 2s -duration 8s -out results.jsonl"
    $run -bin keel-kv -label old -nodes 3        # and -nodes 5
    $run -system etcd -bin etcd -nodes 3         # and -nodes 5
    $run -bin keel-kv -label old -clients 256 -ops put@1000
    ./keel-load -report results.jsonl

- `results.jsonl`: one line for each point. A line with `discarded` is a point that the tool measured again because the machine was not quiet.
- `disk.txt`: output of `keel-load -probe -data DIR`.
- `limits.jsonl`: the same load on a server that answers with the same HTTP and JSON from a map, with no raft and no disk.
- `profile/loop-member-N.txt`: where the raft loop of a member spends its time, for 1 and 256 writers and 1 and 256 readers. The leader is member 3.
- `profile/cpu-leader-*.txt`: CPU profile of the leader with 256 clients.
