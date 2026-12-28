# Tasks

## 1. Parts
- [x] 1.1 `internal/wal`: marks carry data (the manifest)
- [x] 1.2 `internal/lsm`: memory table, table files, flush, merge, views, copy to another member
- [x] 1.3 Compare the tree with a map, with restarts, a full disk, damaged blocks and large tables
- [x] 1.4 `internal/store/member.go`: all rules of one member as a plain struct

## 2. Simulation
- [x] 2.1 Several members with a simulated network, clock and disk, driven by one seed
- [x] 2.2 Check of the log, the tree, linearizability and lost writes at each step
- [x] 2.3 Planted faults: each one must be found
- [ ] 2.4 10,000 runs with the final code

## 3. Real processes
- [x] 3.1 Loop, log goroutine, jobs, peer streams, HTTP API, client
- [x] 3.2 Cluster tests, linearizability with leader kills, power loss of all members
- [x] 3.3 Fast failover, and no needless election with a restarted port, lost packets and slow disks

## 4. Kubernetes
- [x] 4.1 Members found by address, new ids, learners first
- [ ] 4.2 End-to-end run: 100 crashes, 100 kills, 20 partitions, two rounds of scaling, upgrade

## 5. Numbers and switch
- [ ] 5.1 Mutation runs for `lsm` and `store`
- [ ] 5.2 Benchmarks: old, new and etcd, 5 rounds, with the number of syncs
- [ ] 5.3 Data larger than memory, long run with a fixed rate, restart time
- [ ] 5.4 README, diagram, feature map, known limits
- [x] 5.5 Remove `internal/kv`
