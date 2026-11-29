// Command storage runs one storage node: a member of one shard's Raft group.
//
// Environment (set by docker-compose):
//
//	NODE_ID    this node's name, e.g. shard2-node3; must appear in PEERS
//	SHARD_ID   the shard (= Raft group) this node belongs to, e.g. 2
//	PEERS      gRPC addresses of the group's members, in Raft ID order:
//	           shard2-node1:7000,shard2-node2:7000,shard2-node3:7000
//	GRPC_ADDR  gRPC listen address (default :7000)
//	HTTP_ADDR  health and metrics listen address (default :8080)
//	DATA_DIR   Pebble directory for the Raft log (default /data)
//	SEED_DIR   directory holding shard{N}.json (default /seed)
//	RAFT_TICK_MS           Raft tick interval in milliseconds (default 25)
//	RAFT_ELECTION_TICKS    ticks without a leader before an election (default 10)
//	RAFT_HEARTBEAT_TICKS   ticks between leader heartbeats (default 1)
//	RAFT_SNAPSHOT_ENTRIES  applied entries between snapshots (default 100000)
//	RAFT_CATCHUP_ENTRIES   entries kept before a snapshot for catch-up (default 5000)
//	GC_RETENTION_MS        how long finished request and txn records are kept
//	                       for dedup before GC drops them (default 120000, 2 min)
//	FOLLOWER_READS         true: a follower answers ListAvailable from its own
//	                       state while it is close to its leader (default false:
//	                       only the leader answers a browse)
//	FOLLOWER_READ_MAX_STALENESS_MS  how long ago a follower may last have heard
//	                       from its leader and still answer (default: the
//	                       election timeout, RAFT_ELECTION_TICKS x RAFT_TICK_MS)
//	FOLLOWER_READ_MAX_LAG  apply backlog a follower may have and yet answer:
//	                       entries it knows are committed and has not applied
//	                       (default 1000). Not its distance from the leader.
//	COORDINATOR_PEERS  gRPC addresses of the 2PC coordinator group, e.g.
//	           coord-1:7000,coord-2:7000,coord-3:7000. The shard leader asks it
//	           for the decision on a hold that expired without one. Unset:
//	           expired holds stay held (they are never released unilaterally).
package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"google.golang.org/grpc"

	"github.com/quorum-crew/seatsafe/internal/groupclient"
	"github.com/quorum-crew/seatsafe/internal/metrics"
	"github.com/quorum-crew/seatsafe/internal/raftmetrics"
	"github.com/quorum-crew/seatsafe/internal/raftnode"
	"github.com/quorum-crew/seatsafe/internal/raftstore"
	"github.com/quorum-crew/seatsafe/internal/seatsm"
	"github.com/quorum-crew/seatsafe/internal/server"
	"github.com/quorum-crew/seatsafe/internal/shard"
	"github.com/quorum-crew/seatsafe/internal/transport"
)

func main() {
	if err := run(); err != nil {
		log.Fatalf("storage: %v", err)
	}
}

func run() error {
	info := server.InfoFromEnv("storage")
	shardID, err := strconv.ParseUint(os.Getenv("SHARD_ID"), 10, 32)
	if err != nil || shardID == 0 {
		return fmt.Errorf("SHARD_ID must be a positive number, got %q", os.Getenv("SHARD_ID"))
	}
	raftID, ids, addrs, err := parsePeers(info.NodeID, os.Getenv("PEERS"))
	if err != nil {
		return err
	}

	store, err := raftstore.Open(getenv("DATA_DIR", "/data"))
	if err != nil {
		return err
	}
	defer store.Close()

	tr, err := transport.New(uint32(shardID), raftID, addrs)
	if err != nil {
		return err
	}
	defer tr.Close()

	timing, err := raftTimingFromEnv()
	if err != nil {
		return err
	}
	snapEvery, err := positiveIntEnv("RAFT_SNAPSHOT_ENTRIES", raftnode.DefaultSnapshotEntries)
	if err != nil {
		return err
	}
	catchUp, err := positiveIntEnv("RAFT_CATCHUP_ENTRIES", raftnode.DefaultCatchUpEntries)
	if err != nil {
		return err
	}
	pipe, err := pipelineFromEnv()
	if err != nil {
		return err
	}
	retentionMS, err := positiveIntEnv("GC_RETENTION_MS", int(shard.DefaultGCRetention/time.Millisecond))
	if err != nil {
		return err
	}
	retention := time.Duration(retentionMS) * time.Millisecond
	reads, err := followerReadsFromEnv()
	if err != nil {
		return err
	}

	sm := seatsm.New()
	node, err := raftnode.Start(raftnode.Config{
		ID: raftID, Peers: ids, SM: shard.Applier{SM: sm}, Transport: tr, Store: store,
		TickInterval: timing.tick, ElectionTicks: timing.election, HeartbeatTicks: timing.heartbeat,
		SnapshotEntries: uint64(snapEvery), CatchUpEntries: uint64(catchUp),
		DisableLeaderSendFirst: !pipe.sendFirst, DisableEarlyApply: !pipe.earlyApply,
	})
	if err != nil {
		return err
	}
	defer node.Stop()
	tr.SetNode(node)

	// gRPC: Raft traffic, node status, and the shard API.
	gs := grpc.NewServer(grpc.MaxRecvMsgSize(transport.MaxMsgSize))
	tr.Register(gs)
	transport.NewStatusServer(info.NodeID, uint32(shardID), node, addrs).Register(gs)
	reg := metrics.NewRegistry()
	followerReads := reg.NewCounterVec("seatsafe_follower_reads_total",
		"Browses that reached this node as a follower with FOLLOWER_READS on, by result: served, or refused (no leader known, not heard from the leader within the bound, too large an apply backlog, not seeded).", "result")
	for _, r := range shard.FollowerReadResults {
		followerReads.Init(r)
	}
	reads.Count = func(result string) { followerReads.Inc(result) }
	svc := shard.NewService(node, sm, addrs)
	svc.SetFollowerReads(reads)
	svc.Register(gs)
	lis, err := net.Listen("tcp", getenv("GRPC_ADDR", ":7000"))
	if err != nil {
		return err
	}
	go func() {
		if err := gs.Serve(lis); err != nil {
			log.Printf("grpc: %v", err)
		}
	}()

	// HTTP: /healthz (process is up), /readyz (leader known and shard seeded),
	// /metrics (including Raft role, log positions and, on the leader, follower lag).
	mux := http.NewServeMux()
	mux.Handle("/", server.Handler(info, raftmetrics.Writer(strconv.FormatUint(shardID, 10), info.NodeID, node, raftmetrics.NamesFromAddrs(addrs)), reg.Write))
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, _ *http.Request) {
		st := node.Status()
		_, applied, total, seeded := sm.SeedStatus()
		if st.Leader == 0 || !seeded {
			http.Error(w, fmt.Sprintf("not ready: leader=%d seeded %d/%d chunks", st.Leader, applied, total), http.StatusServiceUnavailable)
			return
		}
		fmt.Fprintf(w, "ready node=%s leader=%d term=%d applied=%d\n", info.NodeID, st.Leader, st.Term, st.Applied)
	})
	hs := &http.Server{Addr: getenv("HTTP_ADDR", ":8080"), Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	go func() {
		if err := hs.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Printf("http: %v", err)
		}
	}()

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	go (&shard.Seeder{Node: node, SM: sm, Load: seedLoader(uint32(shardID)), Logf: log.Printf}).Run(ctx)
	go (&shard.Collector{Node: node, Logf: log.Printf, Retention: retention}).Run(ctx)
	if coord := os.Getenv("COORDINATOR_PEERS"); coord != "" {
		g, err := groupclient.New("coordinator", splitList(coord), groupclient.Config{}, groupclient.NewMetrics(reg))
		if err != nil {
			return err
		}
		defer g.Close()
		resolved := reg.NewCounterVec("seatsafe_expired_holds_resolved_total",
			"Expired 2PC holds this node resolved as leader, by the coordinator's decision.", "decision")
		refused := reg.NewCounterVec("seatsafe_2pc_decision_refused_total",
			"Coordinator decisions this shard refused because they contradict its log; should stay 0.", "decision")
		go (&shard.HoldResolver{Node: node, SM: sm, Decide: shard.CoordinatorDecider(g), Logf: log.Printf,
			OnResolved: func(d string) { resolved.Inc(d) }, OnRefused: func(d string) { refused.Inc(d) }}).Run(ctx)
	} else {
		log.Printf("storage %s: COORDINATOR_PEERS not set; expired 2PC holds will not be resolved", info.NodeID)
	}

	log.Printf("storage %s: shard %d, raft id %d, peers %v, raft tick %v, election %d ticks, heartbeat %d ticks, snapshot every %d entries keeping %d, gc retention %v, %s",
		info.NodeID, shardID, raftID, addrs, timing.tick, timing.election, timing.heartbeat, snapEvery, catchUp, retention, describeReads(reads, node.ElectionTimeout()))
	<-ctx.Done()

	log.Printf("storage %s: shutting down", info.NodeID)
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = hs.Shutdown(shutdownCtx)
	stopped := make(chan struct{})
	go func() { gs.GracefulStop(); close(stopped) }()
	select {
	case <-stopped:
	case <-shutdownCtx.Done():
		gs.Stop()
	}
	return nil // deferred: node.Stop, tr.Close, store.Close
}

// parsePeers turns PEERS into Raft IDs (1-based position in the list) and
// addresses, and finds this node's ID by matching NODE_ID to a host name.
func parsePeers(nodeID, peers string) (self uint64, ids []uint64, addrs map[uint64]string, err error) {
	addrs = map[uint64]string{}
	for i, p := range strings.Split(peers, ",") {
		p = strings.TrimSpace(p)
		host, _, err := net.SplitHostPort(p)
		if err != nil {
			return 0, nil, nil, fmt.Errorf("PEERS entry %q: %w", p, err)
		}
		id := uint64(i + 1)
		ids = append(ids, id)
		addrs[id] = p
		if host == nodeID {
			self = id
		}
	}
	if self == 0 {
		return 0, nil, nil, fmt.Errorf("NODE_ID %q is not a host in PEERS %q", nodeID, peers)
	}
	return self, ids, addrs, nil
}

// raftTiming is the Raft clock: how often the node ticks, and how many ticks
// make an election timeout and a heartbeat interval.
type raftTiming struct {
	tick      time.Duration
	election  int
	heartbeat int
}

// Storage nodes tick every 25 ms: heartbeats every 25 ms and an election
// timeout randomized between 250 and 500 ms (10 ticks). Measured with the
// chaos tool (docs/results/2026-11-17-election-tuning.md): failover 0.3-0.8 s
// against 1.2-2.0 s at raftnode's 100 ms default, with no extra elections;
// at 10 ms ticks elections started without a fault.
const defaultTickMS = 25

// raftTimingFromEnv reads RAFT_TICK_MS, RAFT_ELECTION_TICKS and
// RAFT_HEARTBEAT_TICKS. Unset variables give 25 ms, 10 ticks and 1 tick.
// etcd/raft requires the election timeout to be longer than the heartbeat
// interval.
func raftTimingFromEnv() (raftTiming, error) {
	tickMS, err := positiveIntEnv("RAFT_TICK_MS", defaultTickMS)
	if err != nil {
		return raftTiming{}, err
	}
	election, err := positiveIntEnv("RAFT_ELECTION_TICKS", 10)
	if err != nil {
		return raftTiming{}, err
	}
	heartbeat, err := positiveIntEnv("RAFT_HEARTBEAT_TICKS", 1)
	if err != nil {
		return raftTiming{}, err
	}
	if election <= heartbeat {
		return raftTiming{}, fmt.Errorf("RAFT_ELECTION_TICKS (%d) must be greater than RAFT_HEARTBEAT_TICKS (%d)", election, heartbeat)
	}
	return raftTiming{tick: time.Duration(tickMS) * time.Millisecond, election: election, heartbeat: heartbeat}, nil
}

// pipeline is which of the two Ready loop changes are on (raftnode.Config).
type pipeline struct{ sendFirst, earlyApply bool }

// pipelineFromEnv reads RAFT_LEADER_SEND_FIRST and RAFT_EARLY_APPLY, both on
// by default. With both false the Raft loop persists, sends and applies in
// that order for every Ready.
func pipelineFromEnv() (pipeline, error) {
	sendFirst, err := boolEnv("RAFT_LEADER_SEND_FIRST", true)
	if err != nil {
		return pipeline{}, err
	}
	earlyApply, err := boolEnv("RAFT_EARLY_APPLY", true)
	if err != nil {
		return pipeline{}, err
	}
	return pipeline{sendFirst: sendFirst, earlyApply: earlyApply}, nil
}

// followerReadsFromEnv reads FOLLOWER_READS, FOLLOWER_READ_MAX_STALENESS_MS
// and FOLLOWER_READ_MAX_LAG. Follower reads are off unless FOLLOWER_READS is
// true; an unset bound is left zero, which the shard service turns into the
// election timeout and 1000 entries.
func followerReadsFromEnv() (shard.FollowerReads, error) {
	on, err := boolEnv("FOLLOWER_READS", false)
	if err != nil {
		return shard.FollowerReads{}, err
	}
	r := shard.FollowerReads{Enabled: on}
	if os.Getenv("FOLLOWER_READ_MAX_STALENESS_MS") != "" {
		ms, err := positiveIntEnv("FOLLOWER_READ_MAX_STALENESS_MS", 0)
		if err != nil {
			return shard.FollowerReads{}, err
		}
		r.MaxStaleness = time.Duration(ms) * time.Millisecond
	}
	if os.Getenv("FOLLOWER_READ_MAX_LAG") != "" {
		lag, err := positiveIntEnv("FOLLOWER_READ_MAX_LAG", 0)
		if err != nil {
			return shard.FollowerReads{}, err
		}
		r.MaxLag = uint64(lag)
	}
	return r, nil
}

// describeReads is the follower-read setting for the startup log line.
func describeReads(r shard.FollowerReads, electionTimeout time.Duration) string {
	if !r.Enabled {
		return "follower reads off"
	}
	staleness, lag := r.MaxStaleness, r.MaxLag
	if staleness <= 0 {
		staleness = electionTimeout
	}
	if lag == 0 {
		lag = shard.DefaultFollowerReadMaxLag
	}
	return fmt.Sprintf("follower reads on (leader heard within %v, apply backlog at most %d entries)", staleness, lag)
}

func boolEnv(key string, def bool) (bool, error) {
	v := os.Getenv(key)
	if v == "" {
		return def, nil
	}
	b, err := strconv.ParseBool(v)
	if err != nil {
		return false, fmt.Errorf("%s must be true or false, got %q", key, v)
	}
	return b, nil
}

func positiveIntEnv(key string, def int) (int, error) {
	v := os.Getenv(key)
	if v == "" {
		return def, nil
	}
	n, err := strconv.Atoi(v)
	if err != nil || n <= 0 {
		return 0, fmt.Errorf("%s must be a positive whole number, got %q", key, v)
	}
	return n, nil
}

func getenv(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

// splitList splits a comma-separated list, dropping blanks.
func splitList(s string) []string {
	var out []string
	for _, p := range strings.Split(s, ",") {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	return out
}
