# Measurement day: summary

One row per step and variant (or fault and target): the mean over its runs. Failover and availability come from the chaos runs; throughput and p50/p99.9 only exist for load runs.

| Step | Variant or fault | Runs | Achieved /s | Confirmed orders /s | p50 ms | p99 ms | p99.9 ms | UNKNOWN | Audit | Bookings | Failover client ms | Failover Raft ms | Availability % |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| ramp | ramp | 3 | max 7500 | 4221 | 1.9 | 10.0 | 58.6 | 0 | 3/3 PASS | 3/3 PASS | - | - | - |
| fresh | fresh | 3 | 6000 | 6000 | 2.1 | 7.7 | 27.5 | 0 | 3/3 PASS | 3/3 PASS | - | - | - |
| users-10k | users-10k | 3 | 17032 | 2386 | 216.9 | 5001.2 | 5001.2 | 21081 | 3/3 PASS | 3/3 PASS | - | - | - |
| flash | flash | 3 | 6000 | 1572 | 2.1 | 9.5 | 48.2 | 0 | 3/3 PASS | 3/3 PASS | - | - | - |
| cross-shard | cross-20% | 3 | 6000 | 6000 | 2.5 | 37.1 | 410.9 | 0 | 3/3 PASS | 3/3 PASS | - | - | - |
| cross-shard | single-shard | 3 | 6000 | 6000 | 2.2 | 7.8 | 41.0 | 0 | 3/3 PASS | 3/3 PASS | - | - | - |
| faults | az-outage, zone | 3 | - | - | - | 10.5 | - | 0 | 3/3 PASS | 3/3 PASS | 286 | 224 | 100.0 |
| faults | kill-leader, coordinator | 3 | - | - | - | 7.1 | - | 0 | 3/3 PASS | 3/3 PASS | 397 | 300 | - |
| faults | kill-leader, shard | 3 | - | - | - | 9.7 | - | 0 | 3/3 PASS | 3/3 PASS | 462 | 313 | - |
| faults | none (control) | 6 | - | - | - | 7.3 | - | 0 | 6/6 PASS | 6/6 PASS | - | - | - |
| faults | partition, coordinator | 3 | - | - | - | 9.3 | - | 0 | 3/3 PASS | 3/3 PASS | 1119 | 326 | - |
| faults | partition, shard | 3 | - | - | - | 18.7 | - | 0 | 3/3 PASS | 3/3 PASS | 614 | 346 | - |
| faults | pause-leader, coordinator | 3 | - | - | - | 11.7 | - | 0 | 3/3 PASS | 3/3 PASS | 1123 | 324 | - |
| faults | pause-leader, shard | 3 | - | - | - | 11.4 | - | 0 | 3/3 PASS | 3/3 PASS | 614 | 323 | - |
| coord-700-load | cross-20% | 1 | 6000 | 6000 | 2.6 | 33.0 | 338.7 | 0 | 1/1 PASS | 1/1 PASS | - | - | - |
| coord-700-load | single-shard | 1 | 6000 | 6000 | 2.2 | 8.8 | 33.7 | 0 | 1/1 PASS | 1/1 PASS | - | - | - |
| coord-700-faults | az-outage, zone | 1 | - | - | - | 8.4 | - | 0 | 1/1 PASS | 1/1 PASS | 400 | 385 | 100.0 |
| coord-700-faults | kill-leader, coordinator | 1 | - | - | - | 5.7 | - | 0 | 1/1 PASS | 1/1 PASS | 395 | 319 | - |
| coord-700-faults | kill-leader, shard | 1 | - | - | - | 6.5 | - | 0 | 1/1 PASS | 1/1 PASS | 400 | 282 | - |
| coord-700-faults | none (control) | 2 | - | - | - | 6.1 | - | 0 | 2/2 PASS | 2/2 PASS | - | - | - |
| coord-700-faults | partition, coordinator | 1 | - | - | - | 7.3 | - | 0 | 1/1 PASS | 1/1 PASS | 819 | 295 | - |
| coord-700-faults | partition, shard | 1 | - | - | - | 18.4 | - | 0 | 1/1 PASS | 1/1 PASS | 615 | 264 | - |
| coord-700-faults | pause-leader, coordinator | 1 | - | - | - | 7.0 | - | 0 | 1/1 PASS | 1/1 PASS | 819 | 253 | - |
| coord-700-faults | pause-leader, shard | 1 | - | - | - | 10.6 | - | 0 | 1/1 PASS | 1/1 PASS | 616 | 305 | - |
| pipeline-ab | pipeline-off | 3 | 6000 | 6000 | 2.3 | 9.6 | 33.2 | 0 | 3/3 PASS | 3/3 PASS | - | - | - |
| pipeline-ab | pipeline-on | 3 | 6000 | 6000 | 2.2 | 7.6 | 28.4 | 0 | 3/3 PASS | 3/3 PASS | - | - | - |
| follower-reads | reads-follower | 3 | 500 | 500 | 2.2 | 4.4 | 16.1 | 0 | 3/3 PASS | 3/3 PASS | - | - | - |
| follower-reads | reads-leader | 3 | 500 | 500 | 2.2 | 8.1 | 17.5 | 0 | 3/3 PASS | 3/3 PASS | - | - | - |
| shards | shards-1 | 3 | 6000 | 6000 | 2.8 | 166.3 | 260.3 | 0 | 3/3 PASS | 3/3 PASS | - | - | - |
| shards | shards-2 | 3 | 6000 | 6000 | 2.2 | 9.0 | 47.3 | 0 | 3/3 PASS | 3/3 PASS | - | - | - |
| shards | shards-3 | 3 | 6000 | 6000 | 2.1 | 8.8 | 25.7 | 0 | 3/3 PASS | 3/3 PASS | - | - | - |
| single-node | replicas-1 | 3 | 6000 | 6000 | 1.0 | 3.1 | 23.5 | 0 | 3/3 PASS | 3/3 PASS | - | - | - |
| single-node | replicas-3 | 3 | 6000 | 6000 | 2.2 | 8.9 | 28.2 | 0 | 3/3 PASS | 3/3 PASS | - | - | - |

## Time and cost

| Step | Time | Cost at the hourly rate |
|---|---|---|
| bench | 38m29s | $1.48 |
| faults | 39m42s | $1.52 |
| coord-timeout | 17m13s | $0.66 |
| ab | 27m58s | $1.07 |
| scaling | 27m59s | $1.07 |
| tick | 0m00s | $0.00 |
| **Total** | 2h31m | $5.80 |
