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
