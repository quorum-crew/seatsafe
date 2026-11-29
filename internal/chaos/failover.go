package chaos

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/quorum-crew/seatsafe/internal/loadgen"
	"github.com/quorum-crew/seatsafe/internal/shardmap"
)

// A failover is measured twice, neither time by polling the cluster: a poll
// can be no finer than one round of metrics reads, which is a docker exec or
// an ssh connection per node, and on Docker Desktop that alone is about half
// a second.
//
// The fault time is when this tool started the fault's command (Fault.At),
// on its own clock.
//
//   - Client side, reported first: from the load generator's history, among
//     the orders touching the group whose first attempt began within
//     ClientWindow (2 s) after the fault time, the one that waited longest:
//     from its first attempt to its answer, retries with the same request_id
//     on other routers included. The command takes a moment to act, so the
//     orders in flight when the leader actually goes began after the fault
//     time and are in the window. It is leader_recovery_seconds (first
//     failed attempt to the next answer) seen one hop further out, taken per
//     order, so that a router that recovers late is not hidden by one that
//     recovers early. Its resolution is the spacing of the group's orders
//     before it (ClientFailover.Spacing).
//   - Raft side, reported second: from when the group's other nodes last
//     heard from the old leader (seatsafe_raft_previous_leader_heard_seconds)
//     to when the last of them learned of the new one
//     (seatsafe_raft_leader_since_seconds), both stamped by the nodes
//     themselves and read once, near the end of the fault. The leader sends
//     a heartbeat every tick (25 ms), so the start is within a tick of the
//     leader going, whatever the fault is. (Docker's events are no
//     substitute: a network disconnect's event comes when the disconnect
//     has finished, which on Docker Desktop can be after the new leader is
//     in place.) Clocks: one machine's on the local cluster; on AWS, the
//     hosts' NTP-disciplined clocks (see ClockReport).

// ClientWindow is how long after the fault time an order's first attempt
// may begin and still count for the client-side failover.
const ClientWindow = 2 * time.Second

// RaftFailover is a group's failover as its nodes recorded it.
type RaftFailover struct {
	Leader int // the leader the nodes outside the fault agree on; 0 if they do not
	// Changed is whether that leader is new since the fault; if not, D is 0.
	Changed bool
	Heard   time.Time // when the last of them last heard from the old leader
	Since   time.Time // when the last of them learned of the new one
	D       time.Duration
	Err     string
}

// raftFailover reads, once, the leader that the group's nodes outside
// exclude agree on, when the last of them learned of it and when the last
// of them heard from the leader before it. A leader they learned of before
// notBefore was not replaced by the fault: the failover is 0.
func (c *Cluster) raftFailover(ctx context.Context, group int, exclude []string, notBefore time.Time) RaftFailover {
	rf := RaftFailover{D: -1}
	type read struct {
		m   map[string]float64
		err error
	}
	var svcs []string
	for _, n := range NodeIDs {
		if svc := Service(group, n); !slices.Contains(exclude, svc) {
			svcs = append(svcs, svc)
		}
	}
	if len(svcs) == 0 {
		rf.Err = "no node outside the fault"
		return rf
	}
	reads := make([]read, len(svcs))
	var wg sync.WaitGroup
	for i, svc := range svcs {
		wg.Add(1)
		go func() {
			defer wg.Done()
			m, err := c.Metrics(ctx, svc)
			reads[i] = read{m, err}
		}()
	}
	wg.Wait()
	unix := func(v float64) time.Time {
		if v <= 0 {
			return time.Time{}
		}
		return time.Unix(0, int64(v*1e9))
	}
	for i, r := range reads {
		if r.err != nil {
			rf.Err = fmt.Sprintf("%s: %v", svcs[i], r.err)
			return rf
		}
		l := int(r.m["seatsafe_raft_leader_id"])
		if l == 0 || slices.Contains(exclude, Service(group, l)) || (rf.Leader != 0 && l != rf.Leader) {
			rf.Leader, rf.Err = 0, "the nodes outside the fault do not agree on a leader among themselves"
			return rf
		}
		rf.Leader = l
		since := unix(r.m["seatsafe_raft_leader_since_seconds"])
		if since.IsZero() {
			rf.Err = svcs[i] + " does not report seatsafe_raft_leader_since_seconds"
			return rf
		}
		if since.After(rf.Since) {
			rf.Since = since
		}
		if h := unix(r.m["seatsafe_raft_previous_leader_heard_seconds"]); h.After(rf.Heard) {
			rf.Heard = h
		}
	}
	if rf.Since.Before(notBefore) {
		rf.D = 0
		return rf
	}
	rf.Changed = true
	if rf.Heard.IsZero() || rf.Heard.After(rf.Since) {
		rf.Err = "no node reports when it last heard from the old leader"
		return rf
	}
	rf.D = rf.Since.Sub(rf.Heard)
	return rf
}

// ClientFailover is a group's failover as the load generator saw it.
type ClientFailover struct {
	// D is how long the order that waited longest waited: from its first
	// attempt to its answer; -1 if no order of the group was first sent in
	// the window. Start is its first attempt (history time base).
	D     time.Duration
	Start int64
	// StartUnixNs is Start on the wall clock (set by clientFailovers).
	StartUnixNs int64
	// Spacing is the longest time between two orders of the group being
	// first sent, in the second before Start: the client's resolution.
	Spacing time.Duration
	// Touched is how many orders of the whole history touch the group: 0
	// means the load never used it (no cross-shard orders, for the
	// coordinator), and there is nothing to measure.
	Touched int
	// Orders is how many orders of the group were first sent in the
	// window, and Unanswered how many of them got no answer at all (each
	// counts with its last attempt's return, a lower bound).
	Orders, Unanswered int
}

// GroupOf returns, for the shard map at path, a function telling whether an
// attempt touches group g: a shard if any of its seats is there, the
// coordinator if the order is cross-shard.
func GroupOf(path string) (func(a loadgen.Attempt, g int) bool, error) {
	m, err := shardmap.Load(path)
	if err != nil {
		return nil, err
	}
	return func(a loadgen.Attempt, g int) bool {
		if g == CoordinatorGroup {
			if a.Cross != nil {
				return *a.Cross
			}
			first := -1
			for _, s := range a.Seats {
				if sh := shardOf(m, s); first == -1 {
					first = sh
				} else if sh != first {
					return true
				}
			}
			return false
		}
		for _, s := range a.Seats {
			if shardOf(m, s) == g {
				return true
			}
		}
		return false
	}, nil
}

func shardOf(m *shardmap.Map, seat string) int {
	parts := strings.SplitN(seat, "/", 3)
	if len(parts) < 2 {
		return 0
	}
	sh, _ := m.Lookup(parts[0], parts[1])
	return int(sh)
}

// MeasureClientFailover finds, among the orders touching a group whose first
// attempt began in [from, to) (ns in the history's time base; from is the
// fault time and to is ClientWindow later), the one that waited longest from
// its first attempt to its answer (the return of its first OK attempt, or of
// its last attempt if none was OK). An order first sent before from does not
// count, however long it waited.
func MeasureClientFailover(attempts []loadgen.Attempt, touches func(loadgen.Attempt) bool, from, to int64) ClientFailover {
	cf := ClientFailover{D: -1, Spacing: -1}
	type order struct {
		first, answer, last int64
		ok                  bool
	}
	orders := map[string]*order{}
	for _, a := range attempts {
		if !touches(a) {
			continue
		}
		o := orders[a.RequestID]
		if o == nil {
			o = &order{first: a.CallNs, answer: -1, last: a.ReturnNs}
			orders[a.RequestID] = o
		}
		o.first, o.last = min(o.first, a.CallNs), max(o.last, a.ReturnNs)
		if a.Code == "OK" && (!o.ok || a.ReturnNs < o.answer) {
			o.answer, o.ok = a.ReturnNs, true
		}
	}
	cf.Touched = len(orders)
	var starts []int64
	for _, o := range orders {
		starts = append(starts, o.first)
		end := o.answer
		if !o.ok {
			end = o.last
		}
		if o.first < from || o.first >= to {
			continue
		}
		cf.Orders++
		if !o.ok {
			cf.Unanswered++
		}
		if d := time.Duration(end - o.first); d > cf.D || (d == cf.D && o.first < cf.Start) {
			cf.D, cf.Start = d, o.first
		}
	}
	if cf.D < 0 {
		return cf
	}
	sort.Slice(starts, func(i, j int) bool { return starts[i] < starts[j] })
	prev := int64(-1)
	for _, t := range starts {
		if t < cf.Start-int64(time.Second) || t > cf.Start {
			continue
		}
		if prev >= 0 {
			cf.Spacing = max(cf.Spacing, time.Duration(t-prev))
		}
		prev = t
	}
	return cf
}

// clientFailovers measures the client-side failover of each group in groups
// from the history in dir, for a fault whose command was started at fault
// (wall clock).
func clientFailovers(dir, shardMap string, groups []int, fault time.Time) (map[int]ClientFailover, error) {
	from, to := fault, fault.Add(ClientWindow)
	var sum struct {
		Started int64 `json:"started_unix_ns"`
	}
	b, err := os.ReadFile(filepath.Join(dir, "summary.json"))
	if err != nil {
		return nil, err
	}
	if err := json.Unmarshal(b, &sum); err != nil {
		return nil, err
	}
	if sum.Started == 0 {
		return nil, fmt.Errorf("summary.json has no started_unix_ns")
	}
	touches, err := GroupOf(shardMap)
	if err != nil {
		return nil, err
	}
	f, err := os.Open(filepath.Join(dir, "history.jsonl"))
	if err != nil {
		return nil, err
	}
	defer f.Close()
	attempts, err := loadgen.ReadHistory(f)
	if err != nil {
		return nil, err
	}
	out := map[int]ClientFailover{}
	for _, g := range groups {
		cf := MeasureClientFailover(attempts, func(a loadgen.Attempt) bool { return touches(a, g) },
			from.UnixNano()-sum.Started, to.UnixNano()-sum.Started)
		if cf.D >= 0 {
			cf.StartUnixNs = sum.Started + cf.Start
		}
		out[g] = cf
	}
	return out, nil
}
