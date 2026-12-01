# SeatSafe

SeatSafe is a distributed ticket booking system that never sells the same seat twice, even when
servers crash. Seats are split over shards; each shard is a Raft group of three storage nodes that
keep the seat state in a replicated log, so a booking is confirmed only once a majority has it on
disk. A stateless router sends an order to the leader of the shard that owns its seats, and an
order that spans shards goes through a coordinator group that runs two-phase commit, itself
replicated with Raft. Every request carries an id, so a retry after a crash or a timeout returns
the first answer instead of booking twice. A CSE 512 (Distributed Database Systems) project at
ASU by Quorum Crew.

## Architecture

```
                clients / load generators
                          |
                          |  BookSeats, ListAvailableSeats (gRPC)
                          v
                 +------------------+
                 |      router      |  stateless; any number of them
                 +------------------+
        one shard |                | two or more shards
                  |                v
                  |      +--------------------+
                  |      |    coordinator     |  Raft group 0, 3 nodes
                  |      |  two-phase commit  |  logs the decision first
                  |      +--------------------+
                  |          | Prepare, then Commit or Abort
                  v          v
   +---------------+  +---------------+  +---------------+
   |    shard 1    |  |    shard 2    |  |    shard 3    |   one Raft group each:
   | leader + 2    |  | leader + 2    |  | leader + 2    |   a leader and two followers,
   | followers     |  | followers     |  | followers     |   the log in Pebble
   +---------------+  +---------------+  +---------------+
```

- **Router** (`cmd/router`): finds each shard's leader, follows redirects, retries with the same
  request id. A browse may go to a follower (see Follower reads).
- **Storage node** (`cmd/storage`): one member of a shard's Raft group. The seat state machine
  applies bookings, holds, commits and aborts in log order, and remembers every request id.
- **Coordinator** (`cmd/coordinator`): Raft group 0, for orders across shards.
- **Shard map** (`deploy/shardmap.json`): which shard owns which section of which event.

### Cross-shard orders

An order with seats on two or more shards goes from the router to the coordinator group (Raft
group 0), which runs two-phase commit: it logs the order, asks every shard to hold its seats
(300 ms), logs COMMIT if all of them did and ABORT otherwise, and then tells the shards. The
decision is in the coordinator's Raft log before any shard hears it, so a new coordinator leader
finishes what the old one started: it resends logged decisions and aborts orders that had none.

The load generator sends such orders with `-cross-shard-frac 0.2`, and its audit then also checks
that every cross-shard order is all or nothing.

Metrics are `seatsafe_coordinator_*` on the coordinator nodes' `/metrics`;
`seatsafe_coordinator_protocol_violations_total` must stay 0.

## Run locally

Requires Go 1.24+ and Docker Desktop.

### Generate the dataset

Run this once before `docker compose up` (the files are gitignored):

```bash
go run ./cmd/datagen -out deploy   # writes deploy/shardmap.json and deploy/seed/shard{N}.json
```

The default is one 50,000-seat flash event plus 4 events of 4,800 seats (69,200 seats total).
See `go run ./cmd/datagen -h` for options.

### Start the cluster

```bash
docker compose up -d --build --wait   # start router, 9 storage nodes, 3 coordinators, monitoring
docker compose ps                     # all seatsafe containers should be "healthy"
curl localhost:8080/healthz           # router health check
docker compose down                   # stop everything
```

- Prometheus: http://localhost:9090/targets
- Grafana: http://localhost:3000, dashboard **SeatSafe → SeatSafe overview** (no login): bookings by
  outcome, latency p50/p99/p99.9, leader and term per shard, follower lag, nodes up, router retries
  and failover time. It is provisioned from `deploy/grafana/provisioning/dashboards/`; edits made in
  the UI are lost on restart, so export the JSON back into that folder to keep them.

### Tests

```bash
go vet ./... && go test -race ./...
```

## Run on AWS

`cmd/clusterctl` runs SeatSafe on the machines of an inventory (`deploy/aws/inventory.yaml`): it generates
and copies the configuration, starts and resets the cluster, runs benchmark presets from several load
generator hosts with one merged result and one audit, and runs chaos campaigns (kill, pause, partition,
zone outage) with the audit and the bookings verdict per run. [docs/aws.md](docs/aws.md) has the contract
with whoever provisions the machines, the runbook, the costs, and how to try all of it on one machine.

The measurement day is one script, `scripts/aws-day.sh`: smoke test, chaos campaign, benchmarks,
faults, A/B runs and scaling, in order of importance, resumable, with one summary table at the
end. `docs/aws.md`, "Measurement day", has the order, the time each step takes and what to look
at in Grafana.

## Run the chaos campaign

`cmd/chaos` runs the load generator against the cluster again and again, and
injects one fault into each run, picked at random:

| Fault | What happens |
|---|---|
| `kill-leader`, `kill-follower` | SIGKILL a shard's leader (or a follower), restart it a few seconds later |
| `isolate-leader`, `isolate-follower` | disconnect the node from the network, then reconnect it |
| `pause-leader` | freeze the leader's process (`docker pause`), like a long GC pause |
| `quorum-loss` | kill two of a shard's three nodes, so it cannot commit, then restart them |
| `delay-shard` | 50-200 ms network delay on every node of a shard (`tc netem`) |
| `kill-router` | SIGKILL the router and restart it |
| `rolling-restart` | restart a shard's nodes one after another |
| `partition` | disconnect the current leader of the `-target` group (a shard, or the coordinator) from the network, then reconnect it |

A run passes only if the load generator's correctness audit passes (no seat
double-booked, every confirmed seat taken, nothing taken without an order),
the run's bookings are linearizable (below), and every shard and the
coordinator heal after the load: one leader that every replica agrees on, and
all three replicas at the same applied index.

```bash
go run ./cmd/datagen -out deploy
docker compose build
go run ./cmd/chaos -runs 20              # a quick check, about 15 minutes
go run ./cmd/chaos -runs 500 -seed 1     # the full campaign; the same seed replays the same faults
```

Results go to `results/chaos-<timestamp>/`: `summary.md` (per fault: runs,
failures, failover time and recovery time), `runs.csv`, and `run-NNNN/` with
each run's load generator output and history. Failover is measured from the
fault until the rest of the shard agrees on a new leader; recovery from the
heal until every replica has caught up. Both are sampled through `docker
exec`, so they are accurate to a few hundred milliseconds; the router's
`seatsafe_groupclient_leader_recovery_seconds` gives the client's view. `-faults kill-leader,quorum-loss` limits the
fault kinds, `-target coordinator` aims them at the coordinator group,
`-stop-on-fail` stops at the first failure and leaves the cluster as it is,
and `go run ./cmd/chaos -h` lists the rest.

### Linearizability check

Every chaos run's history is checked with
[Porcupine](https://github.com/anishathalye/porcupine), one seat at a time
(`internal/linearize` documents the model). Each order is one operation per
seat: `CONFIRMED` books a seat that must have been free, `SEAT_UNAVAILABLE`
naming the seat is legal only if it was taken, an order that never got an
answer (`UNKNOWN`) may have taken effect at any time up to the end of the
history, and a failed cross-shard order may have held the seat until its
Abort arrived. The history also records what `ListAvailableSeats` returned
before the run, after it, and during it (`loadgen -browse-rate`), and each
listing is a read of every seat it covers.

The check gives two results:

- **Bookings**: the orders, the pre-run baseline and the post-run final read
  (both taken while the cluster is quiet). This is the verdict: a run, and
  `checkhistory`'s exit code, pass or fail on it.
- **Stale browses**: the listings taken during the load are checked
  separately, against the bookings. A browse that contradicts them is
  reported as `stale browses: N (seats ...)` and does not fail anything.
  `-no-browses` skips this.

```bash
go run ./cmd/checkhistory -linearizable results/<run>/history.jsonl
```

When the bookings fail it prints the first bad seat with its operations and
writes Porcupine's visualization of that seat next to the history. The check
is bounded by `-timeout`; a bookings check that runs out of time is reported
as `TIMEOUT` (exit code 3), never as a pass. Histories written before listings
were recorded are still checked, more weakly (orders against each other).

### Unattended campaign

```bash
scripts/campaign.sh                  # 20 runs at 300 orders/s; needs only Docker
go run ./cmd/chaos -campaign -runs 20   # the same, with a local Go
```

The runs go through kill-leader, pause-leader, partition and a no-fault
control in turn, the faults alternating between a shard and the coordinator,
with a fifth of the orders cross-shard and a few browses per second. The
cluster is wiped every 5 runs, after any run that did not pass, and when less
than 3 GiB of memory is free before a run; otherwise the next run waits 9 s
(`-hold-drain`), so that any hold a cross-shard order left behind is
resolved before the next baseline. A run that breaks (the cluster
does not come up, the load generator dies) is recorded as `CRASH` or `FAIL`
and the campaign carries on. `summary.md` is rewritten after every run with
one row per run (fault, target, failover, the audit's rules a to e, the
bookings verdict PASS/FAIL/TIMEOUT, stale browses, check time, UNKNOWN
orders, elections) and the totals of each.

## Settings

Every node is configured through its environment. `docker-compose.yml` sets them for the local
cluster and `clusterctl gen -set KEY=VALUE` for the machines of an inventory.

| Variable | Node | Default | What it does |
|---|---|---|---|
| `RAFT_TICK_MS` | storage, coordinator | 25 | Raft tick: a heartbeat goes out every `RAFT_HEARTBEAT_TICKS` ticks |
| `RAFT_ELECTION_TICKS` | storage, coordinator | 10 | ticks without hearing from the leader before an election (250 to 500 ms, randomized) |
| `RAFT_HEARTBEAT_TICKS` | storage, coordinator | 1 | ticks between a leader's heartbeats |
| `RAFT_SNAPSHOT_ENTRIES` | storage | 100000 | applied entries between snapshots |
| `RAFT_CATCHUP_ENTRIES` | storage | 5000 | entries kept before a snapshot, so a follower can catch up from the log |
| `ROUTER_SHARD_ATTEMPT_MS` | router | 500 | deadline of one attempt to a shard; what a client waits when a shard leader stops answering without closing its connections |
| `ROUTER_COORD_ATTEMPT_MS` | router | 1000 | the same for one attempt to the coordinator |
| `ROUTER_FOLLOWER_READS` | router | false (true in compose and `clusterctl gen`) | browses go to a shard's nodes in turn, with one fallback to the leader |
| `FOLLOWER_READS` | storage | false (true in compose and `clusterctl gen`) | a follower answers a browse while it is close to its leader |
| `FOLLOWER_READ_MAX_STALENESS_MS` | storage | the election timeout, 250 | how long ago a follower may last have heard from its leader and still answer |
| `FOLLOWER_READ_MAX_LAG` | storage | 1000 | a follower's apply backlog (entries it knows are committed and has not applied) at which it still answers; not its distance from the leader |
| `RAFT_LEADER_SEND_FIRST` | storage, coordinator | true | a leader sends its appends before its own fsync |
| `RAFT_EARLY_APPLY` | storage, coordinator | true | entries already on this node's disk are applied without waiting for the next fsync |
| `GC_RETENTION_MS` | storage, coordinator | 120000 | how long a finished request or transaction is remembered, so that a retry gets the first answer |
| `HOLD_TTL_MS` | coordinator | 5000 | how long a shard holds seats for a cross-shard order before it asks the coordinator for the decision |

Both attempt timeouts must be shorter than the 2 s client deadline; the router refuses to start
otherwise.

### Follower reads for browsing

`ListAvailableSeats` may be a little stale: the booking that follows it is always checked by the
shard's leader. So a browse does not have to load the leader. Two switches, both `false` unless
set, and both set to `true` in `docker-compose.yml` and in what `clusterctl gen` writes:

- `ROUTER_FOLLOWER_READS` (router): each shard's part of a browse goes to the shard's three nodes
  in turn, with the shard attempt timeout, instead of to its leader. If that node fails or
  refuses, the router asks the leader, once. Bookings and cross-shard orders never take this path.
- `FOLLOWER_READS` (storage): a follower answers a browse from its own state while all of these
  hold, and otherwise refuses with the leader's address, as it does for a booking:
  - it knows a leader;
  - it heard from that leader within `FOLLOWER_READ_MAX_STALENESS_MS` (default: the election
    timeout, `RAFT_ELECTION_TICKS` x `RAFT_TICK_MS`, 250 ms);
  - its apply backlog is at most `FOLLOWER_READ_MAX_LAG` (default 1000): entries it knows are
    committed and has not applied yet;
  - the shard is seeded.

The time rule is what bounds staleness: a follower that is cut off from its leader stops
answering within the staleness bound, instead of answering out of a state that only gets older.
The lag rule bounds the follower's own backlog and nothing more. It is **not** "at most 1000
entries behind the leader": a leader only tells a follower a commit index the follower already
has, so one that is still catching up after a restart, or whose acknowledgements are lost (a
one-way partition), keeps hearing from its leader with no backlog and answers from older state
until it has caught up. Fine for browsing; the booking is decided by the leader.

With `FOLLOWER_READS` off only the leader answers a browse. With the router's switch on and the
storage nodes' off, every follower refuses and two browses in three cost one extra call (the
fallback) for nothing, so turn them on and off together. A follower that hangs without closing
its connections (a paused process) costs its share of browses the full shard attempt timeout,
500 ms, before the fallback: browse p99 shows it during a pause fault.

Metrics: `seatsafe_router_browse_total{source="follower|leader|fallback"}` on the router, one per
shard call, and `seatsafe_follower_reads_total{result="served|refused_no_leader|refused_stale|refused_lag|refused_unseeded"}`
on every storage node. For an A/B on one build, turn both off with one variable:

```bash
FOLLOWER_READS=false docker compose up -d
```

### Raft loop (pipeline) flags

Storage and coordinator nodes read two switches for the order in which the Raft loop handles a
Ready (`internal/raftnode`, `handleReady`). Both default to `true`; set `false` to turn one off.

- `RAFT_LEADER_SEND_FIRST`: a leader sends its appends and heartbeats before its own fsync, so
  its followers write the entries at the same time. It still counts its own copy only after its
  fsync.
- `RAFT_EARLY_APPLY`: committed entries that are already on this node's disk are applied
  without waiting for the fsync of the Ready that commits them.

With both `false` every Ready is persisted, then sent, then applied, as before #50. Each node
can set them on its own; either order is safe. They are meant for before/after measurements on
one build: for the "before" side, set `RAFT_LEADER_SEND_FIRST=false RAFT_EARLY_APPLY=false` on
every storage and coordinator node.

## Results

Laptop measurements from during development are in [docs/results](docs/results). The numbers
below come from the AWS cluster (`scripts/aws-day.sh`): 19 hosts in three availability zones of
us-east-1, 1,000,000 seats, `main` at `b5a9e7f`, Nov 29 to 30. The full tables, every run's
time and the Grafana screenshots are in
[docs/results/2026-11-30-aws](docs/results/2026-11-30-aws/README.md).

| Measurement | Result |
|---|---|
| Highest rate with p99 under 100 ms (fresh seats) | 7,500 orders/s in all three repeats; the ramp then ran out of fresh seats, so this is the highest rate tested, not a ceiling |
| Throughput at 80% of that rate: orders/s achieved, confirmed/s | 6000 achieved, 6000 confirmed |
| Latency at that rate: p50 / p99 / p99.9 | 2.1 / 7.7 / 27.5 ms |
| Flash sale and 10,000 closed-loop users: confirmed/s, p99 | flash sale at 6000/s: 1572 confirmed/s, p99 9.5 ms. 10,000 users: 2386 confirmed/s, p99 5 s, overloaded ([open note](docs/results/2026-11-30-aws/README.md#open-users-10k)) |
| Cross-shard orders (20%): throughput, p99 | 6000 orders/s, p99 37.1 ms (7.8 ms with none) |
| Scaling: 1, 2 and 3 shards; 1 against 3 replicas | p99 at 6000 orders/s: 166 / 9.0 / 8.8 ms; 3.1 against 8.9 ms |

Median over the 500-run campaign, 55 or 56 runs per row:

| Fault | Client failover | Raft failover |
|---|---|---|
| Leader killed, shard | 395 ms | 318 ms |
| Leader paused, shard | 614 ms | 313 ms |
| Leader partitioned, shard | 614 ms | 334 ms |
| Leader killed, coordinator | 398 ms | 303 ms |
| Leader paused, coordinator | 1120 ms | 293 ms |
| Leader partitioned, coordinator | 1119 ms | 308 ms |

| Measurement | Result |
|---|---|
| Zone outage: orders answered during the outage | 100% in each of 55 outages (177,793 orders) |
| Chaos campaign: runs passed (audit and bookings verdict), of 500 | 500 |
| Double-booked seats over the whole campaign | 0 (5,522,783 seats confirmed) |

## Layout

- `cmd/router`, `cmd/storage`, `cmd/coordinator`: entry points for each node type
- `cmd/clusterctl`, `internal/clusterctl`, `internal/inventory`: clusters on real machines (docs/aws.md)
- `internal/coordinator`, `internal/coordsm`: the 2PC coordinator and its replicated state machine
- `internal/server`: shared health and metrics endpoints
- `deploy/`: Prometheus and Grafana config
- `scripts/`: benchmark, campaign and measurement-day scripts
