package router_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	seatsafev1 "github.com/quorum-crew/seatsafe/gen/seatsafe/v1"
	"github.com/quorum-crew/seatsafe/internal/fakecluster"
	"github.com/quorum-crew/seatsafe/internal/router"
)

// followerEnv is a router with follower reads on, in front of a fake cluster
// whose followers answer browses (FOLLOWER_READS on every storage node). One
// booking is made first, so the router knows every shard's leader (node 0).
func followerEnv(t *testing.T) *env {
	t.Helper()
	e := newEnvWith(t, fakecluster.SmallDataset, router.Config{FollowerReads: true})
	for _, g := range e.cluster.Shards {
		g.SetFollowerReads(true)
	}
	// In each shard's second section, which the tests leave alone.
	for i, section := range []string{"sec-104", "sec-105", "sec-106"} {
		if resp := e.mustBook(fmt.Sprintf("warm-%d", i), "warm", flash(section, 1, 1)); resp.GetOutcome() != confirmed {
			t.Fatalf("warm-up booking in %s: %v", section, resp)
		}
	}
	return e
}

// browse lists one section of the flash event through the router and
// returns its free seats.
func (e *env) browse(section string) ([]string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	resp, err := e.client.ListAvailableSeats(ctx, &seatsafev1.ListAvailableSeatsRequest{EventId: "evt-flash", SectionId: section})
	if err != nil {
		return nil, err
	}
	var free []string
	for _, s := range resp.GetSections() {
		free = append(free, s.GetAvailableSeatIds()...)
	}
	return free, nil
}

func (e *env) mustBrowse(section string, want int) {
	e.t.Helper()
	free, err := e.browse(section)
	if err != nil || len(free) != want {
		e.t.Fatalf("browse %s: %d free seats, %v; want %d", section, len(free), err, want)
	}
}

func (e *env) lists(shard uint32) [3]int64 {
	var out [3]int64
	for i, n := range e.cluster.Shards[shard].Nodes {
		out[i] = n.Lists()
	}
	return out
}

func (e *env) sources() [3]float64 {
	b := e.router.Metrics.Browse
	return [3]float64{b.Value(router.SourceFollower), b.Value(router.SourceLeader), b.Value(router.SourceFallback)}
}

// With follower reads on, a shard's browses go to its three nodes in turn:
// each gets a third, and two thirds are answered by followers.
func TestFollowerReadsGoToEveryNodeInTurn(t *testing.T) {
	e := followerEnv(t)
	for range 30 {
		e.mustBrowse("sec-101", 50) // shard 1
	}
	if got := e.lists(1); got != [3]int64{10, 10, 10} {
		t.Fatalf("shard 1's nodes got %v browses, want 10 each", got)
	}
	if got := e.lists(2); got != [3]int64{} {
		t.Fatalf("shard 2's nodes got %v browses of a section it does not own", got)
	}
	if got := e.sources(); got != [3]float64{20, 10, 0} {
		t.Fatalf("browse sources follower/leader/fallback = %v, want 20/10/0", got)
	}
	// A browse of the whole event asks one node of every shard, and each
	// shard keeps its own turn.
	for range 3 {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		resp, err := e.client.ListAvailableSeats(ctx, &seatsafev1.ListAvailableSeatsRequest{EventId: "evt-flash"})
		cancel()
		if err != nil || len(resp.GetSections()) != 6 {
			t.Fatalf("whole event: %d sections, %v", len(resp.GetSections()), err)
		}
	}
	if s1, s2, s3 := e.lists(1), e.lists(2), e.lists(3); s1 != [3]int64{11, 11, 11} || s2 != [3]int64{1, 1, 1} || s3 != [3]int64{1, 1, 1} {
		t.Fatalf("after 3 whole-event browses: shard 1 %v, shard 2 %v, shard 3 %v", s1, s2, s3)
	}
}

// With follower reads off, the default, every browse goes to the leader.
func TestBrowseGoesToLeaderWithFollowerReadsOff(t *testing.T) {
	e := newEnv(t, fakecluster.SmallDataset)
	for _, g := range e.cluster.Shards {
		g.SetFollowerReads(true) // the nodes would answer; the router does not ask them
	}
	for range 9 {
		e.mustBrowse("sec-101", 50)
	}
	if got := e.lists(1); got != [3]int64{9, 0, 0} {
		t.Fatalf("shard 1's nodes got %v browses, want all 9 on the leader", got)
	}
	if got := e.sources(); got != [3]float64{0, 9, 0} {
		t.Fatalf("browse sources follower/leader/fallback = %v, want 0/9/0", got)
	}
}

// A follower that refuses (cut off from its leader, too far behind, or with
// follower reads off) costs one more call, to the leader, and the browse
// still gets the right answer.
func TestRefusingFollowerFallsBackToLeader(t *testing.T) {
	e := followerEnv(t)
	e.mustBook("b1", "alice", flash("sec-101", 1, 1))
	e.mustBook("b2", "alice", flash("sec-101", 1, 2))
	e.cluster.Shards[1].Nodes[1].SetRefuseReads(true)
	for range 6 { // two rounds over the three nodes
		free, err := e.browse("sec-101")
		if err != nil || len(free) != 48 || free[0] != "R01-S003" {
			t.Fatalf("browse with a refusing follower: %d free, first %v, %v; want 48 from R01-S003", len(free), free[:min(1, len(free))], err)
		}
	}
	// Node 0 (the leader): its own 2 turns and the 2 fallbacks. Node 1: its
	// 2 turns, refused. Node 2: its 2 turns.
	if got := e.lists(1); got != [3]int64{4, 2, 2} {
		t.Fatalf("shard 1's nodes got %v browses, want [4 2 2]", got)
	}
	if got := e.sources(); got != [3]float64{2, 2, 2} {
		t.Fatalf("browse sources follower/leader/fallback = %v, want 2/2/2", got)
	}

	// Storage nodes with follower reads off refuse on both followers.
	e.cluster.Shards[1].Nodes[1].SetRefuseReads(false)
	e.cluster.Shards[1].SetFollowerReads(false)
	for range 3 {
		e.mustBrowse("sec-101", 48)
	}
	if got := e.sources(); got != [3]float64{2, 3, 4} {
		t.Fatalf("with the nodes' follower reads off: follower/leader/fallback = %v, want 2/3/4", got)
	}
}

// A follower that cannot be reached is the same: one fallback to the leader,
// the right answer, and no second try on that node.
func TestDeadFollowerFallsBackToLeader(t *testing.T) {
	e := followerEnv(t)
	e.mustBook("b1", "alice", flash("sec-101", 1, 1))
	dead := e.cluster.Shards[1].Nodes[2]
	dead.SetDown(true)
	for range 6 {
		free, err := e.browse("sec-101")
		if err != nil || len(free) != 49 || free[0] != "R01-S002" {
			t.Fatalf("browse with a dead follower: %d free, %v; want 49 from R01-S002", len(free), err)
		}
	}
	// The dead node counts nothing. The leader: its 2 turns and 2 fallbacks.
	if got := e.lists(1); got != [3]int64{4, 2, 0} {
		t.Fatalf("shard 1's nodes got %v browses, want [4 2 0]", got)
	}
	if got := e.sources(); got != [3]float64{2, 2, 2} {
		t.Fatalf("browse sources follower/leader/fallback = %v, want 2/2/2", got)
	}
}

// The fallback is one call through the leader path, counted once: with no
// leader at all, that path keeps looking for one, as it does without
// follower reads, and the browse ends with the caller's deadline.
func TestFallbackWithoutLeaderEndsWithTheDeadline(t *testing.T) {
	e := followerEnv(t)
	g := e.cluster.Shards[1]
	g.SetNoLeader()
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	_, err := e.client.ListAvailableSeats(ctx, &seatsafev1.ListAvailableSeatsRequest{EventId: "evt-flash", SectionId: "sec-101"})
	if status.Code(err) != codes.DeadlineExceeded {
		t.Fatalf("browse with no leader: %v, want DeadlineExceeded", err)
	}
	// The router counts when its handler returns, a moment after the client
	// has its error.
	deadline := time.Now().Add(2 * time.Second)
	for e.sources()[2] == 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if got := e.sources(); got != [3]float64{0, 0, 1} {
		t.Fatalf("browse sources follower/leader/fallback = %v, want 0/0/1", got)
	}
}

// Bookings never take the follower path: with follower reads on, every Book
// still reaches only the leader, and cross-shard orders go through the
// coordinator as before.
func TestBookingsStillGoOnlyToTheLeader(t *testing.T) {
	e := followerEnv(t)
	for i := range 12 {
		e.mustBrowse("sec-101", 50-i) // browses in between move the turn
		if resp := e.mustBook(fmt.Sprintf("b%d", i), "alice", flash("sec-101", 4+i/10, 1+i%10)); resp.GetOutcome() != confirmed {
			t.Fatalf("booking %d: %v", i, resp)
		}
	}
	if resp := e.mustBook("x1", "alice", flash("sec-101", 2, 1), flash("sec-102", 2, 1)); resp.GetOutcome() != confirmed || !resp.GetCrossShard() {
		t.Fatalf("cross-shard booking: %v", resp)
	}
	for id, g := range e.cluster.Shards {
		for i, n := range g.Nodes[1:] {
			if n.Books() != 0 {
				t.Fatalf("shard %d follower %d got %d Book calls", id, i+1, n.Books())
			}
		}
	}
	// 12 here and the warm-up booking of followerEnv.
	if got := e.cluster.Shards[1].Nodes[0].Books(); got != 13 {
		t.Fatalf("shard 1's leader got %d Book calls, want 13", got)
	}
	// After leadership moves, a booking follows the leader, not the turn.
	e.cluster.Shards[1].SetLeader(2)
	for i := range 6 {
		if resp := e.mustBook(fmt.Sprintf("m%d", i), "bob", flash("sec-101", 3, i+1)); resp.GetOutcome() != confirmed {
			t.Fatalf("booking after the leader moved: %v", resp)
		}
	}
	// Node 0 gets one more, the redirect; node 1 none; node 2 all six.
	nodes := e.cluster.Shards[1].Nodes
	if nodes[0].Books() != 14 || nodes[1].Books() != 0 || nodes[2].Books() != 6 {
		t.Fatalf("Book calls after the leader moved to node 2: %d, %d, %d; want 14, 0, 6", nodes[0].Books(), nodes[1].Books(), nodes[2].Books())
	}
}
