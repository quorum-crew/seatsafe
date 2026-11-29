package shard

import (
	"slices"
	"sync"
	"testing"
	"time"

	"go.etcd.io/raft/v3"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	seatsafev1 "github.com/quorum-crew/seatsafe/gen/seatsafe/v1"
	"github.com/quorum-crew/seatsafe/internal/raftnode"
)

// readCounts is what a node's FollowerReads.Count was called with.
type readCounts struct {
	mu sync.Mutex
	n  map[string]int
}

func (c *readCounts) add(result string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.n == nil {
		c.n = map[string]int{}
	}
	c.n[result]++
}

func (c *readCounts) get(result string) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.n[result]
}

func (c *readCounts) total() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	t := 0
	for _, n := range c.n {
		t += n
	}
	return t
}

// Every rule of a follower read, one at a time: each row breaks exactly one
// rule of a follower that would otherwise answer, so the row fails if its
// rule is taken out of followerRead.
func TestFollowerReadRules(t *testing.T) {
	now := time.Date(2026, 11, 29, 12, 0, 0, 0, time.UTC)
	const maxStaleness, maxLag = 250 * time.Millisecond, 1000
	healthy := raftnode.Status{ID: 1, Leader: 2, Role: raft.StateFollower, Commit: 5000, Applied: 5000, LeaderHeard: now.Add(-20 * time.Millisecond)}
	for _, tc := range []struct {
		name   string
		change func(*raftnode.Status)
		seeded bool
		want   string
	}{
		{name: "healthy follower", seeded: true, want: ReadServed},
		{name: "no leader known", change: func(s *raftnode.Status) { s.Leader = 0 }, seeded: true, want: ReadRefusedNoLeader},
		{name: "candidate with no leader", change: func(s *raftnode.Status) { s.Leader, s.Role = 0, raft.StateCandidate }, seeded: true, want: ReadRefusedNoLeader},
		{name: "never heard from this leader", change: func(s *raftnode.Status) { s.LeaderHeard = time.Time{} }, seeded: true, want: ReadRefusedStale},
		{name: "heard exactly the bound ago", change: func(s *raftnode.Status) { s.LeaderHeard = now.Add(-maxStaleness) }, seeded: true, want: ReadServed},
		{name: "heard 1 ms longer ago than the bound", change: func(s *raftnode.Status) { s.LeaderHeard = now.Add(-maxStaleness - time.Millisecond) }, seeded: true, want: ReadRefusedStale},
		{name: "cut off for a minute", change: func(s *raftnode.Status) { s.LeaderHeard = now.Add(-time.Minute) }, seeded: true, want: ReadRefusedStale},
		{name: "behind by exactly the bound", change: func(s *raftnode.Status) { s.Applied = s.Commit - maxLag }, seeded: true, want: ReadServed},
		{name: "behind by one entry more than the bound", change: func(s *raftnode.Status) { s.Applied = s.Commit - maxLag - 1 }, seeded: true, want: ReadRefusedLag},
		{name: "has applied nothing", change: func(s *raftnode.Status) { s.Applied = 0 }, seeded: true, want: ReadRefusedLag},
		{name: "not seeded", seeded: false, want: ReadRefusedUnseeded},
		// More than one rule broken: the first in the list is reported.
		{name: "no leader, and behind", change: func(s *raftnode.Status) { s.Leader, s.Applied = 0, 0 }, seeded: true, want: ReadRefusedNoLeader},
		{name: "stale, and behind", change: func(s *raftnode.Status) { s.LeaderHeard, s.Applied = now.Add(-time.Second), 0 }, seeded: true, want: ReadRefusedStale},
		{name: "behind, and not seeded", change: func(s *raftnode.Status) { s.Applied = 0 }, seeded: false, want: ReadRefusedLag},
	} {
		t.Run(tc.name, func(t *testing.T) {
			st := healthy
			if tc.change != nil {
				tc.change(&st)
			}
			if got := followerRead(st, tc.seeded, now, maxStaleness, maxLag); got != tc.want {
				t.Fatalf("followerRead = %s, want %s (status %+v, seeded %v)", got, tc.want, st, tc.seeded)
			}
		})
	}
	if !slices.Contains(FollowerReadResults, ReadServed) || len(FollowerReadResults) != 5 {
		t.Fatalf("FollowerReadResults = %v", FollowerReadResults)
	}
}

// browse calls ListAvailable on one node and returns the free seats of
// the first section, the status code and the leader trailer.
func browse(t *testing.T, addr string) (free []string, code codes.Code, leader string) {
	t.Helper()
	var trailer metadata.MD
	resp, err := seatsafev1.NewShardServiceClient(conn(t, addr)).ListAvailable(ctx5(t),
		&seatsafev1.ListAvailableSeatsRequest{EventId: "evt-001", SectionId: seat(0, 0).SectionId}, grpc.Trailer(&trailer))
	if l := trailer.Get(LeaderTrailer); len(l) > 0 {
		leader = l[0]
	}
	if err != nil {
		return nil, status.Code(err), leader
	}
	for _, s := range resp.GetSections() {
		free = append(free, s.GetAvailableSeatIds()...)
	}
	return free, codes.OK, leader
}

// waitServes waits until the node at addr answers a browse.
func waitServes(t *testing.T, addr string) []string {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		free, code, _ := browse(t, addr)
		if code == codes.OK {
			return free
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s still refuses to browse: %v", addr, code)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// With follower reads off, which is the default, only the leader answers a
// browse. A follower answers as it does for a write, so the caller goes to
// the leader, and nothing is counted.
func TestBrowseWithFollowerReadsOff(t *testing.T) {
	c := startShard(t, fakeSeed{version: "v1", chunks: 1}, false)
	c.waitSeeded()
	leadID, lead := c.leader()
	if free, code, _ := browse(t, lead.addr); code != codes.OK || len(free) != 10 {
		t.Fatalf("leader: %v, %d free seats; want OK and 10", code, len(free))
	}
	for _, id := range ids {
		if id == leadID {
			continue
		}
		free, code, leader := browse(t, c.nodes[id].addr)
		if code != codes.FailedPrecondition || leader != lead.addr || free != nil {
			t.Fatalf("follower %d: %v, leader trailer %q, %d seats; want FailedPrecondition pointing to %s", id, code, leader, len(free), lead.addr)
		}
		if n := c.counts[id].total(); n != 0 {
			t.Fatalf("follower %d counted %d follower reads with the flag off", id, n)
		}
	}
}

// The leader's answer does not depend on the flag, and is not counted as a
// follower read.
func TestBrowseOnLeaderIsUnchanged(t *testing.T) {
	c := startShardFrom(t, &shard{src: fakeSeed{version: "v1", chunks: 1}, reads: FollowerReads{Enabled: true}})
	c.waitSeeded()
	leadID, lead := c.leader()
	book(t, lead.addr, "req-1", "alice", seat(0, 3))
	free, code, _ := browse(t, lead.addr)
	if code != codes.OK || len(free) != 9 || slices.Contains(free, seat(0, 3).SeatId) {
		t.Fatalf("leader: %v, free %v; want OK and 9 seats without %s", code, free, seat(0, 3).SeatId)
	}
	if n := c.counts[leadID].total(); n != 0 {
		t.Fatalf("the leader counted %d follower reads", n)
	}
}

// A follower with follower reads on answers from its own state, and once a
// booking has been applied there the seat is no longer listed.
func TestFollowerServesBookingOnceApplied(t *testing.T) {
	c := startShardFrom(t, &shard{src: fakeSeed{version: "v1", chunks: 1}, reads: FollowerReads{Enabled: true}})
	c.waitSeeded()
	leadID, lead := c.leader()
	followers := []uint64{leadID%3 + 1, (leadID+1)%3 + 1}
	for _, id := range followers {
		if free := waitServes(t, c.nodes[id].addr); len(free) != 10 {
			t.Fatalf("follower %d lists %d free seats before the booking, want 10", id, len(free))
		}
	}

	booked := seat(0, 4)
	if resp := book(t, lead.addr, "req-1", "alice", booked); resp.Outcome != seatsafev1.BookingOutcome_BOOKING_OUTCOME_CONFIRMED {
		t.Fatalf("booking: %v", resp)
	}
	c.waitIdentical() // the booking is applied on every replica
	for _, id := range followers {
		if c.nodes[id].node.Status().IsLeader() {
			continue // leadership moved meanwhile: not a follower read
		}
		before := c.counts[id].get(ReadServed)
		free := waitServes(t, c.nodes[id].addr)
		if len(free) != 9 || slices.Contains(free, booked.SeatId) {
			t.Fatalf("follower %d still lists %s after applying its booking: %v", id, booked.SeatId, free)
		}
		if c.counts[id].get(ReadServed) == before && !c.nodes[id].node.Status().IsLeader() {
			t.Fatalf("follower %d answered but counted no served follower read", id)
		}
	}
}

// A follower cut off from its leader goes on answering only until the
// staleness bound has passed: then it refuses, first because it has not
// heard from the leader for too long (it still names it, so the caller is
// pointed there), later because it knows no leader at all. Once it is back
// it catches up and answers again, with what was booked meanwhile.
//
// The election timeout is 500 ms to 1 s here and the bound 60 ms, so the
// node is stale but still names its leader for at least 440 ms.
func TestCutOffFollowerRefusesAfterTheStalenessBound(t *testing.T) {
	const bound = 60 * time.Millisecond
	c := startShardFrom(t, &shard{src: fakeSeed{version: "v1", chunks: 1}, electionTicks: 50,
		reads: FollowerReads{Enabled: true, MaxStaleness: bound}})
	c.waitSeeded()
	leadID, lead := c.leader()
	id := leadID%3 + 1
	f := c.nodes[id]
	waitServes(t, f.addr)

	cut := time.Now()
	c.net.Isolate(id) // its Raft traffic is cut; gRPC to it still works
	var refusedAt time.Time
	for deadline := cut.Add(400 * time.Millisecond); time.Now().Before(deadline); time.Sleep(2 * time.Millisecond) {
		asked := time.Now()
		_, code, leader := browse(t, f.addr)
		if code == codes.OK {
			if asked.Sub(cut) > bound+100*time.Millisecond {
				t.Fatalf("cut-off follower still answered %v after the cut (bound %v)", asked.Sub(cut), bound)
			}
			continue
		}
		if code != codes.FailedPrecondition || leader != lead.addr {
			t.Fatalf("cut-off follower refused with %v, leader trailer %q; want FailedPrecondition pointing to %s", code, leader, lead.addr)
		}
		refusedAt = time.Now()
		break
	}
	if refusedAt.IsZero() {
		t.Fatalf("cut-off follower never refused within 400ms (bound %v)", bound)
	}
	if n := c.counts[id].get(ReadRefusedStale); n == 0 {
		t.Fatalf("no browse was counted as refused_stale: %+v", c.counts[id].n)
	}

	// Booked while the follower is cut off: it cannot know.
	booked := seat(0, 7)
	book(t, lead.addr, "req-cut", "bob", booked)

	// It keeps refusing, also after it has given up on its leader.
	deadline := time.Now().Add(5 * time.Second)
	for f.node.Status().Leader != 0 {
		if _, code, _ := browse(t, f.addr); code == codes.OK {
			t.Fatal("cut-off follower answered again while still cut off")
		}
		if time.Now().After(deadline) {
			t.Fatal("cut-off follower never gave up on its leader")
		}
		time.Sleep(10 * time.Millisecond)
	}
	if _, code, leader := browse(t, f.addr); code != codes.Unavailable || leader != "" {
		t.Fatalf("follower with no leader refused with %v, leader trailer %q; want Unavailable and none", code, leader)
	}
	if n := c.counts[id].get(ReadRefusedNoLeader); n == 0 {
		t.Fatalf("no browse was counted as refused_no_leader: %+v", c.counts[id].n)
	}

	c.net.Heal()
	deadline = time.Now().Add(10 * time.Second)
	for {
		free, code, _ := browse(t, f.addr)
		if code == codes.OK && !f.node.Status().IsLeader() {
			// It heard from a leader again; what it lists may lag for a
			// moment, but never beyond what it has applied.
			if !slices.Contains(free, booked.SeatId) {
				break
			}
		} else if code == codes.OK {
			break // it won the election after the heal: the leader path
		}
		if time.Now().After(deadline) {
			t.Fatalf("healed follower does not list the shard without %s: %v %v", booked.SeatId, code, free)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// A follower of a shard that is not seeded refuses, although it hears from
// its leader and is not behind; the leader still answers (with no seats).
func TestUnseededFollowerRefuses(t *testing.T) {
	// A seed file with no chunks is never loaded, so the shard stays unseeded.
	c := startShardFrom(t, &shard{src: fakeSeed{version: "v1", chunks: 0}, reads: FollowerReads{Enabled: true}})
	leadID, lead := c.leader()
	id := leadID%3 + 1
	deadline := time.Now().Add(5 * time.Second)
	for c.counts[id].get(ReadRefusedUnseeded) == 0 {
		_, code, leader := browse(t, c.nodes[id].addr)
		if code == codes.OK && !c.nodes[id].node.Status().IsLeader() {
			t.Fatal("a follower of an unseeded shard answered a browse")
		}
		if time.Now().After(deadline) {
			t.Fatalf("no browse was refused as unseeded (last: %v, leader %q): %+v", code, leader, c.counts[id].n)
		}
		time.Sleep(5 * time.Millisecond)
	}
	if n := c.counts[id].get(ReadServed); n != 0 {
		t.Fatalf("follower of an unseeded shard counted %d served reads", n)
	}
	if _, lead2 := c.leader(); lead2 == lead {
		if free, code, _ := browse(t, lead.addr); code != codes.OK || len(free) != 0 {
			t.Fatalf("leader of an unseeded shard: %v, %d seats; want OK and none", code, len(free))
		}
	}
}

// The staleness bound defaults to the node's election timeout and the lag
// bound to 1000 entries.
func TestFollowerReadDefaults(t *testing.T) {
	c := startShard(t, fakeSeed{version: "v1", chunks: 1}, false)
	_, lead := c.leader()
	s := NewService(lead.node, lead.sm, c.addrs)
	s.SetFollowerReads(FollowerReads{Enabled: true})
	// The test shard ticks every 10 ms with raftnode's default 10 election ticks.
	if s.reads.MaxStaleness != 100*time.Millisecond || s.reads.MaxStaleness != lead.node.ElectionTimeout() {
		t.Fatalf("MaxStaleness = %v, want the election timeout %v (100ms)", s.reads.MaxStaleness, lead.node.ElectionTimeout())
	}
	if s.reads.MaxLag != 1000 {
		t.Fatalf("MaxLag = %d, want 1000", s.reads.MaxLag)
	}
	s.SetFollowerReads(FollowerReads{Enabled: true, MaxStaleness: time.Second, MaxLag: 5})
	if s.reads.MaxStaleness != time.Second || s.reads.MaxLag != 5 {
		t.Fatalf("explicit bounds not kept: %+v", s.reads)
	}
	if NewService(lead.node, lead.sm, c.addrs).reads.Enabled {
		t.Fatal("follower reads are on by default")
	}
}
