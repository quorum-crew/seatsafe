# AWS measurements (Nov 29 to 30)

Everything SeatSafe was measured on in AWS: a 500-run chaos campaign overnight, then the measurement day (`scripts/aws-day.sh`, steps c to g). Every run passed its audit and its bookings verdict: 500 of 500 in the campaign, 83 of 83 on the day.

The tick step (25 vs 50 ms) was skipped; tick length was not compared on AWS. All failover numbers are at 25 ms ticks.

- [summary.md](summary.md): the measurement day's summary, as the script wrote it.
- [run-times.md](run-times.md): start and end of every run of the day, in Arizona time.
- [screenshots/](screenshots): Grafana, for seven of those runs.

One result is open: the `users-10k` runs pass, but the hot shard held elections with no fault injected. See [Open: users-10k](#open-users-10k).

## Setup

| | |
|---|---|
| Region | us-east-1, three availability zones (1a, 1b, 1c) |
| Hosts | 19 |
| Storage | 9 × c6id.large: 3 shards of 3 nodes, one node of each shard in each zone; Raft data on the instance's NVMe |
| Coordinator | 3 × c6id.large, one in each zone |
| Routers | 3 × c6i.large, one in each zone |
| Load generators | 3 × c6i.xlarge, one in each zone |
| Monitor | 1 × t3.medium (Prometheus and Grafana) |
| Build | `main` at `b5a9e7f` |
| Dataset | 1,000,000 seats |
| Settings | the defaults of `clusterctl gen`: 25 ms Raft tick, `ROUTER_SHARD_ATTEMPT_MS=500`, `ROUTER_COORD_ATTEMPT_MS=1000`, pipeline flags and follower reads on |

The campaign ran detached on loadgen-1. The measurement day also ran from loadgen-1, inside the VPC, with the same scripts as on `main`: ssh from the laptop to some of the public addresses dropped intermittently that day.

## Chaos campaign: 500 runs

Seed 20261130, 300 orders/s, about 35 s of load a run, Nov 29 16:49 to Nov 30 05:01 Arizona time. The numbers are from the campaign's `runs.jsonl`.

| | |
|---|---|
| Runs | 500 |
| Verdict PASS (audit and bookings) | 500 |
| Orders audited | 5,550,000 |
| Confirmed seats | 5,522,783 |
| Double-booked seats | 0 |
| Other audit violations (rules b to e) | 0 |
| UNKNOWN orders | 0 |
| Runs with more than one election | 29 (26 of them zone outages) |
| Stale browses | 41 browses, in 31 of the 500 runs. By fault (browses): 28 with a paused leader, 9 partitioned, 2 zone outage, 1 killed, 1 control |

### Failover by fault and target

Client failover is the longest an order of the group waited, first attempt to answer, when it was first sent within 2 s of the fault. Raft failover is from the followers last hearing the old leader to the last of them knowing the new one.

| Fault | Target | Runs | Pass | Client median ms | Client p95 ms | Client max ms | Raft median ms | Raft max ms |
|---|---|---|---|---|---|---|---|---|
| kill-leader | shard | 56 | 56 | 395 | 599 | 804 | 318 | 758 |
| kill-leader | coordinator | 56 | 56 | 398 | 598 | 600 | 303 | 470 |
| pause-leader | shard | 56 | 56 | 614 | 616 | 621 | 313 | 456 |
| pause-leader | coordinator | 55 | 55 | 1120 | 1139 | 1139 | 293 | 465 |
| partition | shard | 56 | 56 | 614 | 618 | 1377 | 334 | 800 |
| partition | coordinator | 55 | 55 | 1119 | 1130 | 1138 | 308 | 449 |
| none (control) | - | 111 | 111 | - | - | - | - | - |

Raft elects a new leader in about 0.3 s whatever the fault. What the client waits depends on how the old leader goes away:

- A killed leader closes its connections, so the router retries at once and the client waits about as long as the election: 0.4 s.
- A paused or partitioned leader keeps its connections open, so an order already sent to it waits for the router's attempt deadline before the router looks for the new leader. That is 500 ms for a shard and 1000 ms for the coordinator, and the client times are those plus about 115 ms: 614 ms and 1120 ms, with almost no spread.

So a pause or a partition should be read per target. One median over shards and the coordinator together lands on whichever side has one run more.

The slowest run was 237, a partition of shard 1's leader: the election took 800 ms and two rounds, and the slowest order waited 1377 ms.

### Zone outage

| | |
|---|---|
| Runs | 55 (us-east-1a 15, 1b 20, 1c 20) |
| Pass | 55 |
| Orders sent during the outages | 177,793 |
| Orders answered | 100.0% in every run (the fewest in one run: 1,633) |
| Client failover, median / p95 / max | 402 / 615 / 814 ms |
| Raft failover, median / max | 335 / 747 ms (43 runs; in the other 12 no leader was in the zone) |

## Measurement day: load

Three repeats of 60 s each unless said otherwise; every cell is the mean of its runs. All runs: audit PASS, bookings PASS.

| Step | Variant | Runs | Achieved /s | Confirmed orders /s | p50 ms | p99 ms | p99.9 ms | UNKNOWN |
|---|---|---|---|---|---|---|---|---|
| ramp | ramp | 3 | max 7500 | 4221 | 1.9 | 10.0 | 58.6 | 0 |
| fresh | fresh seats at 6000/s | 3 | 6000 | 6000 | 2.1 | 7.7 | 27.5 | 0 |
| users-10k | 10,000 closed-loop users, flash sale | 3 | 17032 | 2386 | 216.9 | 5001.2 | 5001.2 | 21081 |
| flash | flash sale at 6000/s | 3 | 6000 | 1572 | 2.1 | 9.5 | 48.2 | 0 |
| cross-shard | single-shard | 3 | 6000 | 6000 | 2.2 | 7.8 | 41.0 | 0 |
| cross-shard | 20% across two shards | 3 | 6000 | 6000 | 2.5 | 37.1 | 410.9 | 0 |
| coord-700-load | single-shard | 1 | 6000 | 6000 | 2.2 | 8.8 | 33.7 | 0 |
| coord-700-load | 20% across two shards | 1 | 6000 | 6000 | 2.6 | 33.0 | 338.7 | 0 |
| pipeline-ab | pipeline off | 3 | 6000 | 6000 | 2.3 | 9.6 | 33.2 | 0 |
| pipeline-ab | pipeline on | 3 | 6000 | 6000 | 2.2 | 7.6 | 28.4 | 0 |
| follower-reads | leader only | 3 | 500 | 500 | 2.2 | 8.1 | 17.5 | 0 |
| follower-reads | followers | 3 | 500 | 500 | 2.2 | 4.4 | 16.1 | 0 |
| shards | 1 shard | 3 | 6000 | 6000 | 2.8 | 166.3 | 260.3 | 0 |
| shards | 2 shards | 3 | 6000 | 6000 | 2.2 | 9.0 | 47.3 | 0 |
| shards | 3 shards | 3 | 6000 | 6000 | 2.1 | 8.8 | 25.7 | 0 |
| single-node | 1 replica | 3 | 6000 | 6000 | 1.0 | 3.1 | 23.5 | 0 |
| single-node | 3 replicas | 3 | 6000 | 6000 | 2.2 | 8.9 | 28.2 | 0 |

- **Ramp.** The highest rate that kept p99 under 100 ms was 7,500 orders/s in all three repeats (p99 at that step: 49.1, 44.3 and 38.4 ms). In all three the ramp then stopped in its 8,000 step because the dataset ran out of fresh seats, not because the latency limit was passed. So 7,500 is the highest rate the ramp could test with 1,000,000 seats, not a measured ceiling. The fixed-rate steps ran at 80% of it, 6000.
- **Flash sale.** At 6000 orders/s only 1572 are confirmed: the rest ask for seats that are already taken and are refused.
- **Cross-shard.** A fifth of the orders across two shards (2PC) takes p99 from 7.8 to 37.1 ms and p99.9 from 41 to 411 ms at the same rate.
- **Pipeline.** With `RAFT_LEADER_SEND_FIRST` and `RAFT_EARLY_APPLY` on, p99 is 7.6 ms against 9.6 ms and p99.9 28.4 against 33.2 ms; p50 and throughput are the same.
- **Follower reads.** These ran at 500 orders/s, not 6000 (`READS_RATE_CAP`: every browse's history is checked). p99 is 4.4 ms against 8.1 ms. The leader-only p99 was 11.3, 4.8 and 8.0 ms over the three repeats, the follower one 5.0, 4.0 and 4.3 ms, so the direction holds and the size is noisy.
- **Shards.** One shard is near its limit at 6000 orders/s (p99 166 ms). Two and three shards both have room (p99 about 9 ms).
- **Replicas.** One node per group answers with p99 3.1 ms, three with 8.9 ms: what replication costs at this rate.
- **`ROUTER_COORD_ATTEMPT_MS=700`, no fault.** No coordinator attempt timed out in 390,000 orders per variant, and no first answer was replayed.

## Measurement day: faults

Step `faults` is three repeats of a 9-run mix; `coord-700-faults` is the mix once with `ROUTER_COORD_ATTEMPT_MS=700`. All runs: audit PASS, bookings PASS, 0 UNKNOWN orders.

| Step | Fault, target | Runs | p99 ms | Failover client ms | Failover Raft ms | Availability % |
|---|---|---|---|---|---|---|
| faults | kill-leader, shard | 3 | 9.7 | 462 | 313 | - |
| faults | kill-leader, coordinator | 3 | 7.1 | 397 | 300 | - |
| faults | pause-leader, shard | 3 | 11.4 | 614 | 323 | - |
| faults | pause-leader, coordinator | 3 | 11.7 | 1123 | 324 | - |
| faults | partition, shard | 3 | 18.7 | 614 | 346 | - |
| faults | partition, coordinator | 3 | 9.3 | 1119 | 326 | - |
| faults | az-outage, zone | 3 | 10.5 | 286 | 224 | 100.0 |
| faults | none (control) | 6 | 7.3 | - | - | - |
| coord-700-faults | kill-leader, shard | 1 | 6.5 | 400 | 282 | - |
| coord-700-faults | kill-leader, coordinator | 1 | 5.7 | 395 | 319 | - |
| coord-700-faults | pause-leader, shard | 1 | 10.6 | 616 | 305 | - |
| coord-700-faults | pause-leader, coordinator | 1 | 7.0 | 819 | 253 | - |
| coord-700-faults | partition, shard | 1 | 18.4 | 615 | 264 | - |
| coord-700-faults | partition, coordinator | 1 | 7.3 | 819 | 295 | - |
| coord-700-faults | az-outage, zone | 1 | 8.4 | 400 | 385 | 100.0 |
| coord-700-faults | none (control) | 2 | 6.1 | - | - | - |

- The day's numbers match the campaign's: 614 ms and about 1120 ms for a paused or partitioned leader, about 0.4 s for a killed one.
- With the coordinator's attempt deadline at 700 ms, a paused or partitioned coordinator leader costs the client 819 ms, not 1120 ms: the 300 ms taken off the deadline. The shard rows do not move.
- In the third zone outage of `faults` no leader was in the zone, so its failover is 14 ms and 0; that is why the row's means are below the campaign's medians.

## Time and cost

| Step | Time | Cost at $2.30 an hour |
|---|---|---|
| bench | 38m29s | $1.48 |
| faults | 39m42s | $1.52 |
| coord-timeout | 17m13s | $0.66 |
| ab | 27m58s | $1.07 |
| scaling | 27m59s | $1.07 |
| **Total, steps c to g** | 2h31m | $5.80 |

This counts the steps only. The campaign ran for about 12 hours before them, and the cluster was up for about a day.

## Open: users-10k

The three `users-10k` runs pass the audit and the bookings verdict, with no double-booked seat. They are not a clean measurement, though, and the cause is not established.

What the runs show:

| Repeat | Achieved /s | Confirmed /s | UNKNOWN orders | Router retries | p50 ms | p99 ms | Shard 3 Raft term at the end | Shards 1 and 2 |
|---|---|---|---|---|---|---|---|---|
| 1 | 18,743 | 2,549 | 20,219 | 120,245 | 183 | 5001 | 14 | 2 |
| 2 | 16,662 | 2,330 | 11,210 | 95,495 | 280 | 5001 | 5 | 2 |
| 3 | 15,692 | 2,279 | 31,815 | 129,321 | 188 | 5001 | 10 | 2 |

- 10,000 closed-loop users with no think time offer 16,000 to 19,000 orders/s, more than twice the 7,500 the ramp reached. So the cluster is overloaded by design in this step.
- The flash sale's load falls mostly on shard 3 (it commits about 15,000 entries/s in the screenshots, the other two about 5,000). Its Raft term starts at 2 after the reset and ends at 5 to 14: 3 to 12 elections in 65 s with no fault injected. Shards 1 and 2 stay at term 2.
- The UNKNOWN orders are 1.8%, 1.1% and 3.4% of the orders sent in the three repeats (20,219 of 1,124,552; 11,210 of 999,708; 31,815 of 941,543). They are orders that got no answer within the load generator's 5 s retry budget, which is also where p99 sits.
- The same flash sale at 6000 orders/s, open loop, has none of this: term 2 throughout, 0 UNKNOWN, 0 retries, p99 9.5 ms.

What is not known: why the overloaded shard loses its leader. The screenshots of repeat 1 show followers of shard 3 up to 7,500 entries behind and the term climbing from 14:44:30. Whether heartbeats are delayed behind the appends, or the leader's loop is starved, was not looked into. Until it is, read the `users-10k` row as "safe under overload, not stable under overload".

## Screenshots

Grafana (the SeatSafe overview dashboard), one window per run, four screenshots each. Times are Nov 30, Arizona time; the windows are the runs' own start and end from [run-times.md](run-times.md).

The dashboard's panels are rates over Prometheus scrapes. Over windows this short they lag the load and are still rising when the run ends, so the tables above, which come from the load generators, are the measurements; the screenshots show what the cluster was doing. Addresses in the legends are private ones.

| Window | Step, repeat, run | Start | End | Fault |
|---|---|---|---|---|
| Ramp | ramp, 1 | 14:28:44 | 14:31:28 | |
| Fresh seats at 6000/s | fresh, 1 | 14:38:38 | 14:39:43 | |
| 10,000 users | users-10k, 1 | 14:44:12 | 14:45:17 | |
| Shard leader killed | faults, 2, run 1 | 15:20:39 | 15:21:16 | kill-leader, shard 3 (shard3-node2), at 15:20:53 |
| Zone outage | faults, 2, run 9 | 15:32:33 | 15:33:10 | us-east-1c down, at 15:32:41 |
| Pipeline off | pipeline-ab, 1, off | 16:04:24 | 16:05:29 | |
| Pipeline on | pipeline-ab, 1, on | 16:06:14 | 16:07:19 | |

### Ramp

| Step, repeat, run | Start | End | Result |
|---|---|---|---|
| ramp, 1 | 14:28:44 | 14:31:28 | 7,500 orders/s with p99 under 100 ms, as in all three repeats; stopped in the 8,000 step, out of fresh seats |

![Ramp: confirmed bookings, outcomes and latency](screenshots/ramp-throughput-latency.png)
![Ramp: single-shard and cross-shard bookings, browses, leader and term per shard](screenshots/ramp-leaders-terms.png)
![Ramp: committed entries, follower lag, storage nodes up, applied index](screenshots/ramp-commit-lag-nodes-up.png)
![Ramp: router retries, failover time and leader changes seen by the router](screenshots/ramp-router-failover.png)

### Fresh seats at 6000/s

| Step, repeat, run | Start | End | Result |
|---|---|---|---|
| fresh, 1 | 14:38:38 | 14:39:43 | 6000 orders/s confirmed, p99 8.2 ms |

![Fresh seats: confirmed bookings, outcomes and latency](screenshots/fresh-6000-throughput-latency.png)
![Fresh seats: bookings, browses, leader and term per shard](screenshots/fresh-6000-leaders-terms.png)
![Fresh seats: committed entries, follower lag, storage nodes up, applied index](screenshots/fresh-6000-commit-lag-nodes-up.png)
![Fresh seats: router retries, failover time and leader changes seen by the router](screenshots/fresh-6000-router-failover.png)

### 10,000 users

| Step, repeat, run | Start | End | Result |
|---|---|---|---|
| users-10k, 1 | 14:44:12 | 14:45:17 | 2,549 confirmed/s of 18,743; 20,219 UNKNOWN; shard 3 at term 14 |

The run of the open note above: outcomes with DEADLINE_EXCEEDED, latency at the 2 s call deadline, shard 3 changing leader and its term climbing, its followers thousands of entries behind, and the router's retries.

![10,000 users: confirmed bookings, outcomes and latency](screenshots/users-10k-throughput-latency.png)
![10,000 users: bookings, browses, leader and term per shard](screenshots/users-10k-leaders-terms.png)
![10,000 users: committed entries, follower lag, storage nodes up, applied index](screenshots/users-10k-commit-lag-nodes-up.png)
![10,000 users: router retries, failover time and leader changes seen by the router](screenshots/users-10k-router-failover.png)

### Shard leader killed

| Step, repeat, run | Start | End | Result |
|---|---|---|---|
| faults, 2, run 1 | 15:20:39 | 15:21:16 | shard 3's leader (shard3-node2) killed at 15:20:53; client failover 393 ms, Raft 268 ms |

Shard 3's leader moves from node 2 to node 3 and its term from 2 to 3; one storage node is down and comes back, and catches up from about 3,500 entries behind.

![Shard leader killed: confirmed bookings, outcomes and latency](screenshots/kill-leader-shard3-throughput-latency.png)
![Shard leader killed: bookings, browses, leader and term per shard](screenshots/kill-leader-shard3-leaders-terms.png)
![Shard leader killed: committed entries, follower lag, storage nodes up, applied index](screenshots/kill-leader-shard3-commit-lag-nodes-up.png)
![Shard leader killed: router retries, failover time and leader changes seen by the router](screenshots/kill-leader-shard3-router-failover.png)

### Zone outage

| Step, repeat, run | Start | End | Result |
|---|---|---|---|
| faults, 2, run 9 | 15:32:33 | 15:33:10 | us-east-1c down at 15:32:41; every order answered; client failover 402 ms, Raft 278 ms |

Shard 2's leader was in the zone: it moves from node 3 to node 2 and its term from 2 to 3.

The outage is a kill, not a network cut: the zone's five containers (coordinator, router and one node of each shard) get `docker kill -s KILL` and are started again when the fault is healed (`internal/chaos/faults.go:191` and `:295`, `internal/clusterctl/remote.go:83`). In this run they were killed at 15:32:41.9 and started again 6.7 s later. Prometheus scrapes every 5 s and recorded one failed scrape for each of the zone's three storage nodes, at 15:32:46 to 15:32:47. The dashboard drew this window with a point about every 15 s, and a query at that step (15:32:30, 15:32:45, 15:33:00) returns 9 nodes up each time: none of the points fell on the failed scrape, so both "storage nodes up" panels stay at 9 and 1. The outage shows in the leader and term panels (second screenshot) and in the router's retries, failover time and leader changes (fourth).

![Zone outage: confirmed bookings, outcomes and latency](screenshots/az-outage-1c-throughput-latency.png)
![Zone outage: bookings, browses, leader and term per shard](screenshots/az-outage-1c-leaders-terms.png)
![Zone outage: committed entries, follower lag, storage nodes up, applied index](screenshots/az-outage-1c-commit-lag-nodes-up.png)
![Zone outage: router retries, failover time and leader changes seen by the router](screenshots/az-outage-1c-router-failover.png)

### Pipeline off

| Step, repeat, run | Start | End | Result |
|---|---|---|---|
| pipeline-ab, 1, pipeline-off | 16:04:24 | 16:05:29 | 6000 orders/s; mean of the three repeats: p99 9.6 ms, p99.9 33.2 ms |

![Pipeline off: confirmed bookings, outcomes and latency](screenshots/pipeline-off-throughput-latency.png)
![Pipeline off: bookings, browses, leader and term per shard](screenshots/pipeline-off-leaders-terms.png)
![Pipeline off: committed entries, follower lag, storage nodes up, applied index](screenshots/pipeline-off-commit-lag-nodes-up.png)
![Pipeline off: router retries, failover time and leader changes seen by the router](screenshots/pipeline-off-router-failover.png)

### Pipeline on

| Step, repeat, run | Start | End | Result |
|---|---|---|---|
| pipeline-ab, 1, pipeline-on | 16:06:14 | 16:07:19 | 6000 orders/s; mean of the three repeats: p99 7.6 ms, p99.9 28.4 ms |

![Pipeline on: confirmed bookings, outcomes and latency](screenshots/pipeline-on-throughput-latency.png)
![Pipeline on: bookings, browses, leader and term per shard](screenshots/pipeline-on-leaders-terms.png)
![Pipeline on: committed entries, follower lag, storage nodes up, applied index](screenshots/pipeline-on-commit-lag-nodes-up.png)
![Pipeline on: router retries, failover time and leader changes seen by the router](screenshots/pipeline-on-router-failover.png)

## What is not in the repository

The histories, baselines and time series of the runs (about 25 GB for the day and 28 GB for the campaign) stayed on the cluster. From the campaign only `runs.jsonl` was copied off; from the day, the summaries, audits, fault reports and metrics of every run.
