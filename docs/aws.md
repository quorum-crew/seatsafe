# Running SeatSafe on AWS

`cmd/clusterctl` runs SeatSafe experiments on machines that already exist. It reads one file, `deploy/aws/inventory.yaml`, and does everything after provisioning: configuration, start and reset, benchmarks from several load generators, and chaos campaigns.

## Who does what

**Provisioning (Kripal): the Terraform in `deploy/aws/terraform`, described in `deploy/aws/README.md`.** `terraform apply` gives:

- The instances, in three availability zones.
- A local NVMe disk mounted at `/data` on every storage and coordinator host.
- Docker on every host, usable by `ssh_user` without sudo.
- `ssh_user` (ec2-user) with passwordless sudo, and `/opt/seatsafe` owned by it. clusterctl uses sudo for `iptables`, and to make `/opt/seatsafe` if it is ever missing (`push` then gives it to `ssh_user`).
- Security groups: everything open between the hosts, ssh from `admin_cidrs`, and ports 3000 and 9090 of the monitor from `admin_cidrs`.
- chronyd on every host, synced to the Amazon Time Sync Service.
- The campaign's own ssh key at `/opt/seatsafe/ssh_key` on loadgen-1, which every host accepts.
- `deploy/aws/inventory.yaml`, rewritten on every apply, in the format of `deploy/aws/inventory.example.yaml`.

Then `deploy/aws/push-image.sh` builds the SeatSafe image and loads it on every host (the `image` of the inventory). Build it from a commit that has `cmd/clusterctl`: a detached campaign takes the binary out of the image.

**clusterctl (this tool):** everything else. It never creates, stops or resizes an instance.

## The fleet

| Hosts | Role | Instance | Notes |
|---|---|---|---|
| 9 | storage: 3 shards of 3 nodes | c6id.large | Raft log on local NVMe at `/data` |
| 3 | coordinator (Raft group 0) | c6id.large | same |
| 3 | router | c6i.large | stateless, one per zone |
| 3 | loadgen | c6i.xlarge | one per zone; the first one also runs unattended campaigns |
| 1 | monitor | t3.medium | Prometheus and Grafana |

This is the fleet the Terraform makes. `deploy/aws/inventory.example.yaml` is a smaller example of the format (2 routers, 2 load generators); clusterctl takes any number of either.

**Zones:** three zones of us-east-1, with one node of every shard, one coordinator, one router and one load generator in each. Losing a zone then costs every Raft group one node of three, and every group keeps its quorum; the load generators of the other zones move on to the routers that are left. The inventory loader warns if a group has two nodes in one zone.

**Cost:** about $2 an hour with everything running (us-east-1 on-demand; see `deploy/aws/README.md`). Root volumes and traffic between zones come on top. Check the current prices before budgeting.

**Destroy or stop the instances when idle.** `terraform destroy` costs nothing afterwards; a stopped instance costs only its root volume. But see the next section before starting stopped instances again.

## After any stop and start: `clusterctl reset`

`/data` is instance-store NVMe. **AWS wipes it when an instance stops.** A node that came back with an empty `/data` and its old identity would vote with a log it no longer has, which can lose committed bookings.

So:

- Configs, seed files and env files live under `/opt/seatsafe`, never under `/data`.
- `clusterctl reset` gives the cluster a new id, written to every `/opt/seatsafe/cluster-id` and every `/data/.cluster-id`.
- `clusterctl up` refuses to start a node whose `/data` is empty or carries another id.
- Containers are started with `--restart no`, so a wiped node cannot come back by itself after a reboot.
- `clusterctl status` shows such a node as **NEEDS RESET** and exits with code 2.

**After any stop and start of any instance, run `clusterctl reset`.** It wipes every `/data`, starts every node and waits until all are ready. All bookings are lost; the dataset is seeded again.

## Runbook

All commands run from the repository root, on a machine that can ssh to the hosts' public addresses. `-dry-run` before the subcommand prints every command instead of running it.

```sh
# 0. Build clusterctl (no local Go needed)
docker run --rm -v "$PWD:/src" -w /src -e CGO_ENABLED=0 golang:1.24 go build -o bin/clusterctl ./cmd/clusterctl

# 1. Configuration: shard map (peers by private address), seeds, one env file per node
bin/clusterctl gen -seats 1000000

# 2. Copy it to the hosts
bin/clusterctl push

# 3. Start from nothing, and check
bin/clusterctl reset
bin/clusterctl status
```

**Settings.** `gen -set KEY=VALUE` changes a setting in the env files (`-set role:KEY=VALUE` for one role). A key that no role has is an error. The settings: `RAFT_TICK_MS`, `RAFT_ELECTION_TICKS`, `RAFT_HEARTBEAT_TICKS`, `RAFT_SNAPSHOT_ENTRIES`, `RAFT_CATCHUP_ENTRIES`, `GC_RETENTION_MS`, `HOLD_TTL_MS`, `ROUTER_SHARD_ATTEMPT_MS`, `ROUTER_COORD_ATTEMPT_MS`, `RAFT_LEADER_SEND_FIRST`, `RAFT_EARLY_APPLY`, `FOLLOWER_READS`, `FOLLOWER_READ_MAX_LAG`, `ROUTER_FOLLOWER_READS`, `PPROF`.

**Follower reads** are on in what `gen` writes: `ROUTER_FOLLOWER_READS=true` on the routers and `FOLLOWER_READS=true` on the storage nodes. The router sends each shard's part of a browse to the shard's three nodes in turn; a follower answers from its own state while it knows a leader, heard from it within the election timeout (`RAFT_ELECTION_TICKS` x `RAFT_TICK_MS`, 250 ms), and has an apply backlog of at most `FOLLOWER_READ_MAX_LAG` (1000) entries that it knows are committed and has not applied. The time rule is what bounds staleness; the lag rule is about the follower's own backlog, not its distance from the leader, so a follower still catching up after a restart can answer from older state. Otherwise it refuses and the router asks the leader, once. Bookings always go to the leader. For an A/B, turn both off:

```sh
bin/clusterctl gen -set FOLLOWER_READS=false -set ROUTER_FOLLOWER_READS=false && bin/clusterctl push && bin/clusterctl reset
```

or run `bench -preset follower-reads`, which does both sides. `seatsafe_router_browse_total{source}` on the routers says how many shard calls a follower, the leader, or the leader after a fallback answered; `seatsafe_follower_reads_total{result}` on the storage nodes says why a follower refused.

**Smaller clusters.** `gen -shards N` uses the first N shards and `gen -replicas N` the first N nodes of every group (`-replicas 1` is single-node). Every later command works on the layout `gen` last wrote. `down -all` also stops the hosts a smaller layout does not use.

**Other commands.** `up`, `down`, `logs <host>`, `prom` (prints `prometheus.yml`).

**Monitoring.** `gen` also writes the Grafana provisioning (the repository's SeatSafe dashboards from `deploy/grafana`, and a Prometheus data source), and `push` copies it and `prometheus.yml` to the monitor host. Then:

```sh
bin/clusterctl monitor up     # Prometheus and Grafana as containers on the monitor host; waits until both answer
ssh -L 3000:localhost:3000 -L 9090:localhost:9090 ec2-user@<monitor public address>
# Grafana at http://localhost:3000 (anonymous, read-only), folder SeatSafe;
# or directly at the monitor's public address from admin_cidrs (terraform output grafana)
bin/clusterctl monitor down   # removes both containers, and Prometheus' data with them
```

Both use host networking and restart with Docker. The images are those of `docker-compose.yml`. Run `push` and `monitor up` again after a `gen` that changes the hosts.

### Benchmarks

```sh
bin/clusterctl presets
bin/clusterctl bench -preset fresh-at-rate -rate 2000 -duration 60s -repeats 3
bin/clusterctl bench -preset pipeline-ab -rate 1200
```

A run is one load from every load generator host at once:

1. The cluster is reset.
2. Every load generator's clock offset and error bound are read (`chronyc tracking`) and written to the run's `clock.json`.
3. One baseline read of the seats is taken.
4. The workers start at the same wall-clock time, with the rate shared out. Every worker is given every router (`loadgen -router`): worker i starts on router i, and moves on to the next one when a call gets UNAVAILABLE, a connection error or a timeout, retrying the order there with the same request_id. Fresh-seat workers never ask for the same seat.
5. One final read is taken, and the workers' results are merged: HdrHistograms, per-second series and histories.
6. The audit and the Porcupine bookings check run once, on the merged result.

Every preset repeats each variant (3 times by default) and writes `summary.md` with the mean and standard deviation of every metric, plus per-run CPU, memory and disk of every host (`hosts.md`) and every node's `/metrics`.

| Preset | What it compares |
|---|---|
| `ramp` | highest rate that keeps p99 under 100 ms (one load generator: a ramp cannot be merged) |
| `fresh-at-rate`, `flash`, `users-10k` | one workload each |
| `cross-shard` | single-shard against 20% cross-shard orders |
| `shards` (or `shards-1`, `shards-2`, `shards-3`) | 1, 2 and 3 shards |
| `single-node` | 1 against 3 replicas |
| `pipeline-ab` | `RAFT_LEADER_SEND_FIRST` and `RAFT_EARLY_APPLY` off against on, same build, alternating |
| `follower-reads` | browses answered by the leader only against follower reads on, same build, alternating, with as many browses as bookings |
| `tick` | 25 ms against 50 ms Raft ticks, with a leader kill |
| `router-timeout` | shard attempt timeout of 500, 300, 250 and 200 ms, with a paused leader and without a fault |
| `az-outage` | one zone killed under load |

Presets that change settings or the layout generate, push and reset by themselves. The cluster is left in the last variant's configuration.

**Clock skew.** Histories merged from two machines carry two clocks. The check is given `-widen-ms`: every operation's call moves earlier and its return later by the largest offset plus root dispersion of any load generator, plus 1 ms. Widening can only make the check more lenient about order between machines; a real double booking still fails.

### Chaos campaigns

```sh
# From here, attended:
bin/clusterctl campaign -runs 18 -seed 7

# Unattended, on loadgen-1:
bin/clusterctl campaign -detach -name nov21 -runs 90 -seed 7
bin/clusterctl campaign-status -name nov21
bin/clusterctl fetch -name nov21          # copies the results to results/nov21
```

**The mix** (9 steps, in turn): kill, pause and partition the leader of a shard; a no-fault control; the same three on the coordinator; another control; an outage of one zone.

| Fault | How |
|---|---|
| kill | `docker kill -s KILL`, later `docker start` |
| pause | `docker pause`, later `docker unpause` |
| partition | `iptables` on the leader's host: packets from and to the other cluster nodes' private addresses are dropped |
| az-outage | every SeatSafe container in one zone killed at once, restarted later |

**Every run** gets the audit and the bookings verdict, one row in `summary.md`, and totals. An az-outage run also reports every group's failover and the share of orders answered during the outage.

**Failover** is measured twice, and neither is polled (a poll is a `docker exec` or an ssh connection per node, about 0.5 s on Docker Desktop). The fault time is when clusterctl starts the fault's command, on its own clock.

- *Client side, reported first:* from the load generators' history, among the orders to the faulted group whose first attempt began within 2 s after the fault time, the longest wait from first attempt to answer, retries included. Its resolution, the spacing of the group's orders just before, is in `fault.txt`.
- *Raft side, reported second:* from when the group's other nodes last heard from the old leader (`seatsafe_raft_previous_leader_heard_seconds`) to when the last of them learned of the new one (`seatsafe_raft_leader_since_seconds`). The nodes stamp both themselves; the leader sends a heartbeat every 25 ms tick, so the start is within a tick of the leader going, whatever the fault. Read once, near the end of the fault.

The two differ by more than a hop when the old leader is paused or partitioned instead of killed. A killed leader resets its connections and the router retries at once, so the client side is the election plus a retry (about 0.4 s locally). A paused or partitioned leader keeps its connections open, so the router's attempt runs into its deadline first: the client side is then about `ROUTER_SHARD_ATTEMPT_MS` (500) or `ROUTER_COORD_ATTEMPT_MS` (1000) plus a retry, whatever the election took (locally about 0.63 s on a shard and 1.16 s on the coordinator, with Raft-side failovers of 0.3 to 0.45 s). The `router-timeout` preset measures the shard side of this trade-off.

**Partitions cannot lock anyone out.**

- The rules go in a chain of their own (`SEATSAFE_CHAOS`) and name only the private addresses of the other storage, coordinator and router hosts. No rule matches a load generator, the monitor or the machine clusterctl runs from, and no policy or other chain is changed.
- Before the first rule is added, the host is told to remove the chain by itself after 5 minutes. A partition ends even if clusterctl is killed. The timer of one partition cannot end a later one.
- A campaign removes leftovers (a chain, a paused or stopped container) on every node before its first run and when it exits.

**Resuming.** A campaign is resumable: start it again with the same `-name` (or `-out`) and the finished runs are kept.

**`-detach`** puts the image's own `clusterctl`, the inventory and the layout under `/opt/seatsafe` on loadgen-1 and starts the campaign there under `nohup`, using private addresses. The campaign needs an ssh key that every host accepts. The Terraform puts one at `/opt/seatsafe/ssh_key` on loadgen-1. On hosts made another way, `-copy-key` copies the inventory's key there. It copies everything the campaign reads there (the inventory, `gen/layout.json`, `gen/shardmap.json`) and does not start it if one is missing; a campaign without its shard map would run and measure no client failover. It refuses while a campaign of that name is running. `campaign-status` goes by the process id written at the start and prints `RUNNING`, `FINISHED` (every run recorded) or `DIED` (the process is gone with runs missing), the runs done out of the total, and the last run's verdict. A fault run whose client-side failover could not be measured although orders went to the faulted group is an `ERROR` in the summary, never a pass.

### Collecting results

- `bench` and an attended `campaign` write to `results/` on the machine they run from.
- `fetch -name <name>` copies a detached campaign's directory from loadgen-1.
- Load generator hosts keep nothing after a run: each run's files are fetched and removed.

## Measurement day

`scripts/aws-day.sh` runs every experiment we want from the cluster, most important first, with nothing but the clusterctl commands and presets above. It can be stopped anywhere (Ctrl-C) and started again: a step whose results exist is skipped. The chaos campaign runs overnight, before the benchmarks.

**Sunday night: smoke, then the campaign.**

```sh
deploy/aws/push-image.sh      # after terraform apply, from a commit with cmd/clusterctl
scripts/aws-day.sh            # step a, then starts step b and returns; add -campaign-runs 300 if it is late
```

- Step a ends with a 3-run **detached** campaign, about 5 minutes: the script waits for `campaign-status` to say `FINISHED`, fetches it, and checks that every run passed, that every fault run has a real client-side failover (not -1), and that the fetched directory is not nested. This is the first time detach, status and fetch run for real.
- Only if all of that passes does step b start the full campaign, detached on loadgen-1. The script prints when it should be done (about 100 s a run: 500 runs are about 14 hours, 300 about 8.5) and returns.
- The cluster stays up, and nothing else may run on it. The script, started again while the campaign runs, says so and stops.

**Monday: fetch the campaign, then steps c to g.**

```sh
scripts/aws-day.sh                            # the same arguments as on Sunday
cd deploy/aws/terraform && terraform destroy  # when it has printed its last summary
```

- It starts with `campaign-status`. `RUNNING`: it says how many runs are left and when they should be done, and stops; nothing was touched. `FINISHED`: it fetches the campaign into `results/aws/campaign/1`, makes the same checks as for the 3-run one, and goes on with step c. `DIED` (the process is gone with runs missing): it fetches what there is and stops, with the command that carries the campaign on from where it stopped.
- Steps c to g then run in order, about 4 h 40 min.

Other ways to run it: `-skip-disk-check` (a local rehearsal only, see below), `-only <step>`, `-from <step>` (that step and the later ones again; the old results are kept aside as `<step>.old-<time>`; a campaign is never started over, only resumed), `-optional` (also the tick step), `-campaign-runs N` (default 500), `-rate N` (instead of 80% of the ramp's result), `-seats N` (default 1,000,000), `-quick` (a rehearsal: 10 s runs, one repeat, a campaign of 3 runs).

**Every start begins with a look at the hosts**, over ssh, before anything is changed (also on Monday: it is what catches an instance that was stopped and started overnight):

- On every storage and coordinator host, `mountpoint -q /data` must succeed, `findmnt -no SOURCE /data` must name an NVMe device, and `df` must show about the instance store's size (118 GB for a c6id.large, within 20%; `DATA_SIZE_GB` for another type). An instance that was stopped and started has no filesystem there, and Raft would write to the root disk.
- On every load generator, `chronyd` must be active: the history check is widened by the clock error it reports. Each one's offset and root dispersion are printed.
- If a host fails, the script names it and stops. Nothing on the cluster has been touched at that point. Replace the instance (`terraform apply -replace='aws_instance.host["<name>"]'`) and `clusterctl reset`.
- `-skip-disk-check` skips these checks. It is for a rehearsal on one machine, where there is neither NVMe nor chronyd, and for nothing else.

**The campaign and the other steps cannot share the cluster.** A campaign kills nodes and wipes every `/data` every 5 runs; a benchmark resets the cluster before every run. Run together, both are worthless. Every step but the campaign's own asks `campaign-status` first and refuses to start while it says `RUNNING` (or cannot be asked).

**What stops the day.** A run whose audit or bookings verdict is not PASS stops the script at once, with the run named; so does a fault run with no client failover (clusterctl records it as `ERROR`). Settings a step changed are put back first (the env files; the cluster is left as the failed run left it, so look, then `clusterctl reset`).

**Results** are on the machine the script runs from as soon as a step ends: `results/aws/<step>/<repeat>/` holds clusterctl's own `runs.jsonl`, `summary.md` and a directory per run, and `results/aws/summary.md` is one table across all steps (achieved and confirmed orders per second, p50, p99, p99.9, UNKNOWN orders, audit, bookings, client and Raft failover, availability in a zone outage), rewritten after every step, with the time and the cost so far at $2.30 an hour.

### The steps

Times are estimates for the Terraform fleet, from the per-run overheads of a rehearsal on one machine (about 35 s around a load run and 75 s per chaos run there) scaled for ssh to 19 hosts, a 15 s lead and a 1,000,000-seat dataset: about 3.5 minutes per 60 s load run and 100 s per chaos run. The first hour on AWS will tell how good they are; the script prints the real time after every step.

| | Step | What runs | Runs | Estimate |
|---|---|---|---|---|
| a | `smoke` | `gen`, `push`, `reset`; `status`; `fresh-at-rate` at 300/s for 30 s; one `kill-leader` chaos run; `monitor up`; then `campaign -detach` with 3 runs, `campaign-status` until `FINISHED`, `fetch`, and the checks | 5 | 15 min |
| b | `campaign` | `campaign -detach`, 500 runs of the fault mix at 300/s (`-campaign-runs`), on loadgen-1; fetched and checked on the next start | 500 | 14 h, unattended |
| c | `bench` | `ramp`; then at 80% of its result: `fresh-at-rate`, `flash`, `cross-shard`; and `users-10k`. 3 repeats each | 18 | 1 h 15 min |
| d | `faults` | the fault mix, 9 runs, 3 times: kill, pause, partition on a shard and on the coordinator, a zone outage, two controls | 27 | 45 min |
| e | `coord-timeout` | `gen -set ROUTER_COORD_ATTEMPT_MS=700`; `cross-shard` once with no fault; the fault mix once (it has the pause and the partition of the coordinator); settings restored | 11 | 30 min |
| f | `ab` | `pipeline-ab` and `follower-reads`, 3 repeats each; settings restored | 12 | 1 h |
| g | `scaling` | `shards` (1, 2, 3) and `single-node` (1 against 3 replicas), 3 repeats each; layout restored | 15 | 1 h 10 min |
| h | `tick` | `tick` (25 against 50 ms), 3 repeats; only with `-optional` | 6 | 25 min |

Sunday night: 15 minutes at the keyboard, then about 14 hours of campaign. Monday: steps c to g, about 4 h 40 min. Together about 19 hours of cluster time, about $45 at $2.30 an hour; a 300-run campaign saves about 5.5 hours and $13. Destroying the cluster as soon as Monday's last step is done is what keeps it there.

Notes on single steps:

- **ramp** runs on one load generator (a ramp cannot be merged) and stops at the first step whose p99 is over 100 ms. The fixed-rate steps take the median of its three results, times 0.8.
- **coord-timeout** writes `results/aws/coord-700-load/attempt-timeout.md`: the routers' `attempt_timeout` retries against the coordinator, and how many orders were answered as replayed on their first attempt (the router had retried an order that was only slow). Both should be 0 or close to it for 700 ms to be safe.
- **follower-reads** runs at no more than 500 orders/s (`READS_RATE_CAP`). The preset adds as many browses per second from every load generator, each one a whole section, and the history of all of them has to be checked within two minutes.
- **A/B presets** alternate the order of their two sides between repeats only inside one clusterctl call. The script makes one call per repeat, so that each repeat can be resumed, and every repeat runs off, then on.
- **A chaos run** is never shorter than 35 s of load, also with `-quick`.

### What to screenshot in Grafana

`monitor up` runs in the smoke step. Grafana is at the monitor's address (`terraform output grafana`), dashboard **SeatSafe / SeatSafe overview**; set the time range to the step.

| Step | Screenshot |
|---|---|
| a `smoke` | Nodes up (all of them) and Leader and term per shard, as proof the cluster is whole; Prometheus' targets page with every target up; the three leader changes of the 3-run campaign in Leader and term per shard |
| b `campaign` | Leader and term per shard and Nodes up over the whole campaign: the staircase of terms and the dips are the faults. Bookings by outcome over the same range |
| c `bench` | Latency p50/p99/p99.9 and Bookings by outcome over the ramp (the knee is the result); the same two panels for one `fresh-at-rate` run at 80% |
| d `faults` | One run of each fault, zoomed to about a minute: Leader and term per shard, Router retries and failover time, Bookings by outcome (the gap is the failover). For the zone outage also Nodes up |
| e `coord-timeout` | Router retries during the no-fault load (flat is the result); Router retries and failover time for the coordinator's pause and partition, next to the same runs of step d |
| f `ab` | Latency for `pipeline-off` next to `pipeline-on`; for `follower-reads`, Latency and Follower lag for `reads-leader` next to `reads-follower` (per-host CPU is not on the dashboard: it is in each run's `hosts.md`) |
| g `scaling` | Bookings by outcome and Latency for 1, 2 and 3 shards in one range |
| h `tick` | Leader and term per shard and Router retries and failover time for a kill at 25 ms next to one at 50 ms |

### Rehearsal

`scripts/aws-day.sh -quick -optional -skip-disk-check -inventory deploy/aws/inventory.local.yaml -dir results/local/gen -out results/aws-quick` runs every step on one machine in under an hour. Detaching is the one thing it cannot rehearse: a local inventory has no ssh, so both campaigns run attended there, with the same checks afterwards. The copy, fetch and status code was run against a real sshd (`TestSSHAgainstARealHost`), and `clusterctl -dry-run campaign -detach` prints what the real one does; the 3-run campaign of the smoke step is the first whole detached campaign.

## Trying it locally

`deploy/aws/inventory.local.yaml` describes the same cluster on one machine: every host is a container on a Docker network, and commands run directly instead of over ssh.

```sh
docker build -t seatsafe:dev .
C="bin/clusterctl -inventory deploy/aws/inventory.local.yaml -dir results/local/gen"
$C gen && $C push && $C reset && $C status
$C bench -preset fresh-at-rate -rate 300 -duration 20s -repeats 1 -lead 6s
$C monitor up && $C monitor down
$C campaign -runs 9 -seed 1 -lead 6s
$C down
```

What differs from AWS:

- A partition takes the container off the Docker network. The `iptables` commands are covered by tests of the exact command text, and were run against a kernel in a throwaway container (rules added, removed, and removed by the timer). They have not run between two real hosts yet.
- There is one clock, so nothing is widened.
- Per-host CPU and disk numbers are those of the one machine, or missing.
- `monitor up` puts Prometheus and Grafana on the cluster's Docker network and publishes them at http://localhost:9090 and http://localhost:3000.
