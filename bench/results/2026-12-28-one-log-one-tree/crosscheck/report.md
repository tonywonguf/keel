## out/crosscheck.jsonl

3 members, put: operations per second (lowest to highest run), p50 / p99 in ms

| Clients | etcd | etcd-tuned |
|---:|---|---|
| 256 | 12194 (11854 to 12229), 19.73 / 47.70 | 11927 (11828 to 12085), 19.90 / 49.69 |

3 members, get: operations per second (lowest to highest run), p50 / p99 in ms

| Clients | etcd | etcd-tuned |
|---:|---|---|
| 256 | 21469 (21365 to 22461), 10.81 / 29.27 | 21682 (21506 to 22263), 10.78 / 28.66 |
