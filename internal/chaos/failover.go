package chaos

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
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
//   - Raft side: from the moment the fault took effect, as the Docker daemon
//     of the target's host recorded it (the kill, pause or network
//     disconnect event; for an iptables partition, the host's clock right
//     after the rules went in), to the moment the last of the group's other
//     nodes learned of the new leader (seatsafe_raft_leader_since_seconds,
//     stamped by each node's Raft loop). Both are read after the fault is
//     over. Clocks: one machine's on the local cluster; on AWS, the hosts'
//     NTP-disciplined clocks (see ClockReport for their error bound).
//   - Client side: from the load generator's history, the longest stretch
//     during the fault in which no call touching the group was answered,
//     taken from the start of the first call it caught to the next answer:
//     leader_recovery_seconds of the router, seen one hop further out. Its
//     resolution is the spacing of calls to the group (ClientFailover.Spacing).

// Event is one fault-starting event of a container: kill, pause, disconnect,
// or partition.
type Event struct {
	At     time.Time
	Action string
}

// ParseEvents reads lines of "<unix ns> <action> [...]", as printed by
// EventsCmd or docker events with --format '{{.TimeNano}} {{.Action}}'.
func ParseEvents(out string) []Event {
	var evs []Event
	for _, line := range strings.Split(out, "\n") {
		f := strings.Fields(line)
		if len(f) < 2 {
			continue
		}
		ns, err := strconv.ParseInt(f[0], 10, 64)
		if err != nil || ns <= 0 {
			continue
		}
		evs = append(evs, Event{At: time.Unix(0, ns), Action: f[1]})
	}
	return evs
}

// PartitionStampFile is where a host records, in unix ns, the moment its
// iptables partition went in (Remote implementations with host networking).
const PartitionStampFile = "/tmp/seatsafe-chaos-at"

// dockerTime is a time as docker events --since/--until take it.
func dockerTime(t time.Time) string {
	return fmt.Sprintf("%d.%09d", t.Unix(), t.Nanosecond())
}

// EventsCmd is a shell command that prints, one per line, "<unix ns>
// <action>" for each kill, pause or disconnect from network of container
// between since and until. Both must be in the past, or docker events waits
// for more.
func EventsCmd(container, network string, since, until time.Time) string {
	s, u := dockerTime(since), dockerTime(until)
	q := shellQuote(container)
	return fmt.Sprintf("docker events --since %s --until %s --filter container=%s --filter event=kill --filter event=pause --format '{{.TimeNano}} {{.Action}}'; "+
		"id=$(docker inspect -f '{{.Id}}' %s) && docker events --since %s --until %s --filter type=network --filter event=disconnect --filter network=%s "+
		"--format '{{.TimeNano}} {{.Action}} {{index .Actor.Attributes \"container\"}}' | grep \"$id\"; true",
		s, u, q, q, s, u, shellQuote(network))
}

func shellQuote(s string) string { return "'" + strings.ReplaceAll(s, "'", `'\''`) + "'" }

// events returns the fault-starting events of a service between since and
// until.
func (c *Cluster) events(ctx context.Context, service string, since, until time.Time) ([]Event, error) {
	if c.Remote != nil {
		out, err := c.Remote.Events(ctx, service, since, until)
		return ParseEvents(out), err
	}
	name := c.Container(service)
	s, u := dockerTime(since), dockerTime(until)
	out, err := c.Docker.Run(ctx, "events", "--since", s, "--until", u, "--filter", "container="+name,
		"--filter", "event=kill", "--filter", "event=pause", "--format", "{{.TimeNano}} {{.Action}}")
	if err != nil {
		return nil, err
	}
	evs := ParseEvents(out)
	id, err := c.Docker.Run(ctx, "inspect", "-f", "{{.Id}}", name)
	if err != nil {
		return evs, err
	}
	id = strings.TrimSpace(id)
	out, err = c.Docker.Run(ctx, "events", "--since", s, "--until", u, "--filter", "type=network", "--filter", "event=disconnect",
		"--filter", "network="+c.Network(), "--format", `{{.TimeNano}} {{.Action}} {{index .Actor.Attributes "container"}}`)
	if err != nil {
		return evs, err
	}
	for _, line := range strings.Split(out, "\n") {
		if id != "" && strings.Contains(line, id) {
			evs = append(evs, ParseEvents(line)...)
		}
	}
	return evs, nil
}

// faultActions are the events that start each kind of fault.
func faultActions(k Kind) []string {
	switch k {
	case KillLeader, KillFollower, QuorumLoss, KillRouter, AZOutage:
		return []string{"kill"}
	case PauseLeader:
		return []string{"pause"}
	case IsolateLeader, IsolateFollower, Partition:
		return []string{"disconnect", "partition"}
	}
	return nil
}

// FaultAt returns when the fault took effect: the earliest of its events on
// any of its targets between since and until.
func (c *Cluster) FaultAt(ctx context.Context, f *Fault, since, until time.Time) (time.Time, error) {
	actions := faultActions(f.Kind)
	var first time.Time
	var mu sync.Mutex
	var wg sync.WaitGroup
	errs := make([]error, len(f.Targets))
	for i, svc := range f.Targets {
		wg.Add(1)
		go func() {
			defer wg.Done()
			evs, err := c.events(ctx, svc, since, until)
			errs[i] = err
			mu.Lock()
			defer mu.Unlock()
			for _, e := range evs {
				if slices.Contains(actions, e.Action) && (first.IsZero() || e.At.Before(first)) {
					first = e.At
				}
			}
		}()
	}
	wg.Wait()
	if first.IsZero() {
		for _, err := range errs {
			if err != nil {
				return first, err
			}
		}
		return first, fmt.Errorf("no %s event for %s between %s and %s", strings.Join(actions, "/"), strings.Join(f.Targets, ","),
			since.Format(time.RFC3339Nano), until.Format(time.RFC3339Nano))
	}
	return first, nil
}

// RaftFailover is a group's failover as its nodes recorded it.
type RaftFailover struct {
	Leader int       // the leader the nodes outside the fault agree on; 0 if they do not
	Since  time.Time // when the last of them learned of it
	D      time.Duration
	Err    string
}

// raftFailover reads, once, the leader that the group's nodes outside
// exclude agree on and when the last of them learned of it, and returns the
// time from at to then. A group whose leader the fault did not touch learned
// of it before at; its failover is 0.
func (c *Cluster) raftFailover(ctx context.Context, group int, exclude []string, at time.Time) RaftFailover {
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
		since, ok := r.m["seatsafe_raft_leader_since_seconds"]
		if !ok || since <= 0 {
			rf.Err = svcs[i] + " does not report seatsafe_raft_leader_since_seconds"
			return rf
		}
		t := time.Unix(0, int64(since*1e9))
		if t.After(rf.Since) {
			rf.Since = t
		}
	}
	if len(svcs) == 0 {
		rf.Err = "no node outside the fault"
		return rf
	}
	rf.D = max(rf.Since.Sub(at), 0)
	return rf
}

// ClientFailover is a group's failover as the load generator saw it.
type ClientFailover struct {
	D time.Duration // first call caught by the stall to the next answer; -1 if not found
	// Gap is the stall itself: from the last answer before it to the first
	// after it.
	Gap time.Duration
	// Spacing is the longest time between two calls touching the group in
	// the second before the stall: the client's resolution.
	Spacing time.Duration
	Calls   int // calls touching the group in the run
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

// MeasureClientFailover finds, among the attempts touching a group, the
// longest stretch with no answer that overlaps [from, to) (ns in the
// history's time base), and returns the time from the call of the first
// attempt it caught to the answer that ended it. An attempt is caught if it
// was called before that answer and either returned after it or failed
// during the stretch.
func MeasureClientFailover(attempts []loadgen.Attempt, touches func(loadgen.Attempt) bool, from, to int64) ClientFailover {
	cf := ClientFailover{D: -1, Gap: -1, Spacing: -1}
	var mine []loadgen.Attempt
	var answers []int64
	for _, a := range attempts {
		if !touches(a) {
			continue
		}
		mine = append(mine, a)
		if a.Code == "OK" {
			answers = append(answers, a.ReturnNs)
		}
	}
	cf.Calls = len(mine)
	sort.Slice(answers, func(i, j int) bool { return answers[i] < answers[j] })
	best := -1
	for i := 1; i < len(answers); i++ {
		a, b := answers[i-1], answers[i]
		if b <= from || a >= to {
			continue
		}
		if best < 0 || b-a > answers[best]-answers[best-1] {
			best = i
		}
	}
	if best < 0 {
		return cf
	}
	a, b := answers[best-1], answers[best]
	cf.Gap = time.Duration(b - a)
	first := int64(-1)
	for _, x := range mine {
		if x.CallNs >= b {
			continue
		}
		caught := x.ReturnNs >= b || (x.Code != "OK" && x.ReturnNs > a)
		if caught && (first < 0 || x.CallNs < first) {
			first = x.CallNs
		}
	}
	if first < 0 {
		first = a
	}
	cf.D = time.Duration(b - first)
	var calls []int64
	for _, x := range mine {
		if x.CallNs >= first-int64(time.Second) && x.CallNs <= first {
			calls = append(calls, x.CallNs)
		}
	}
	sort.Slice(calls, func(i, j int) bool { return calls[i] < calls[j] })
	for i := 1; i < len(calls); i++ {
		cf.Spacing = max(cf.Spacing, time.Duration(calls[i]-calls[i-1]))
	}
	return cf
}

// clientFailovers measures the client-side failover of each group in groups
// from the history in dir, for a fault between from and to (wall clock).
func clientFailovers(dir, shardMap string, groups []int, from, to time.Time) (map[int]ClientFailover, error) {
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
		out[g] = MeasureClientFailover(attempts, func(a loadgen.Attempt) bool { return touches(a, g) },
			from.UnixNano()-sum.Started, to.UnixNano()-sum.Started)
	}
	return out, nil
}
