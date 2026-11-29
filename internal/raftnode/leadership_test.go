package raftnode

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
)

// proposeAsync proposes with no deadline, as an RPC from a client without one
// would, and returns a channel with the error.
func proposeAsync(n *Node, data string) <-chan error {
	errc := make(chan error, 1)
	go func() {
		_, err := n.Propose(context.Background(), []byte(data))
		errc <- err
	}()
	return errc
}

func waitErr(t *testing.T, errc <-chan error, within time.Duration) error {
	t.Helper()
	select {
	case err := <-errc:
		return err
	case <-time.After(within):
		t.Fatalf("Propose still blocked after %v: a pending proposal hangs when leadership changes", within)
		return nil
	}
}

// A leader cut off from the group steps down (CheckQuorum). A proposal it
// accepted just before must fail with ErrLeadershipLost, not wait forever.
func TestLeaderLossFailsPendingProposal(t *testing.T) {
	c := newCluster(t, 3)
	old := c.waitLeader()
	propose(t, c.nodes[old], "warm-up")

	c.net.Isolate(old)
	errc := proposeAsync(c.nodes[old], "never-commits")

	if err := waitErr(t, errc, 3*time.Second); !errors.Is(err, ErrLeadershipLost) {
		t.Fatalf("pending proposal on the deposed leader returned %v, want ErrLeadershipLost", err)
	}
	if c.nodes[old].Status().IsLeader() {
		t.Fatal("isolated node still claims to be leader")
	}

	// The rest of the group carries on, and after healing everyone agrees.
	lead := c.waitLeader(old)
	propose(t, c.nodes[lead], "after")
	c.net.Heal()
	c.waitApplied(2)
}

// A follower forwards proposals to the leader. If that leader is gone, the
// forwarded proposal is lost; once the follower learns of a new leader (or of
// no leader), its waiting Propose must return instead of hanging.
func TestFollowerProposalFailsWhenLeaderChanges(t *testing.T) {
	c := newCluster(t, 3)
	old := c.waitLeader()
	follower := old%3 + 1

	c.net.Isolate(old)
	errc := proposeAsync(c.nodes[follower], "forwarded-to-a-dead-leader")

	err := waitErr(t, errc, 3*time.Second)
	switch {
	case err == nil:
		// Possible if the follower already became leader itself: fine.
	case errors.Is(err, ErrLeadershipLost), errors.Is(err, raft.ErrProposalDropped):
		// Lost leadership, or the follower already knew there was no leader.
	default:
		t.Fatalf("follower proposal returned %v", err)
	}
}

// Results committed before the change are still delivered: failing pending
// proposals must not throw away answers that are ready.
func TestCommittedResultsSurviveLeaderChange(t *testing.T) {
	c := newCluster(t, 3)
	lead := c.waitLeader()
	for i := range 20 {
		if got := propose(t, c.nodes[lead], string(rune('a'+i))); got != i+1 {
			t.Fatalf("entry %d applied at %d", i+1, got)
		}
	}
	c.net.Isolate(lead)
	newLead := c.waitLeader(lead)
	if got := propose(t, c.nodes[newLead], "z"); got != 21 {
		t.Fatalf("first entry under the new leader applied at %d, want 21", got)
	}
	c.net.Heal()
	c.waitApplied(21)
}

// electionGate is a LogStore that stands in for a slow fsync. Once armed, it
// holds the Save of the Ready that makes its node leader until a proposal is
// waiting on that node: Status already says leader there, so this is what a
// client that proposes the moment it sees a new leader runs into.
type electionGate struct {
	recordingStore
	node   atomic.Pointer[Node]
	armed  *atomic.Bool
	result chan gateResult
}

// gateResult is how the proposal made by an electionGate ended: on which
// node, in which term that node was leading when it proposed, and the error.
type gateResult struct {
	node *Node
	term uint64
	err  error
}

func (g *electionGate) Save(hs raftpb.HardState, ents []raftpb.Entry, snap raftpb.Snapshot, mustSync bool) error {
	n := g.node.Load()
	if n != nil && len(ents) > 0 && n.Status().IsLeader() && g.armed.CompareAndSwap(true, false) {
		term := n.Status().Term
		go func() {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_, err := n.Propose(ctx, []byte("first-proposal-to-the-new-leader"))
			g.result <- gateResult{node: n, term: term, err: err}
		}()
		for deadline := time.Now().Add(time.Second); time.Now().Before(deadline); time.Sleep(time.Millisecond) {
			n.mu.Lock()
			waiting := len(n.waiters)
			n.mu.Unlock()
			if waiting > 0 {
				break
			}
		}
	}
	return g.recordingStore.Save(hs, ents, snap, mustSync)
}

// A node that wins an election has lost nothing. A proposal that reaches it
// while the Ready carrying its leadership is still being persisted must commit,
// not fail with ErrLeadershipLost.
//
// With 10 ms ticks on a slow machine the new leader can also lose its
// leadership for real before that entry commits (a third election, a
// follower's vote arriving late). That fails the proposal correctly, so the
// test retries the round; it fails only when the node is still leader in the
// term it proposed in, which is the false loss #28 fixed. At least
// wantCommitted rounds must reach a new leader and commit.
func TestProposalDuringElectionIsNotFailed(t *testing.T) {
	const (
		wantCommitted   = 10
		retriesPerRound = 5
	)
	net := NewNetwork()
	t.Cleanup(net.Close)
	peers := []uint64{1, 2, 3}
	armed := &atomic.Bool{}
	result := make(chan gateResult, 1)
	nodes := map[uint64]*Node{}
	for _, id := range peers {
		g := &electionGate{armed: armed, result: result}
		n, err := Start(Config{ID: id, Peers: peers, SM: &logSM{}, Transport: net, Store: g,
			TickInterval: 10 * time.Millisecond, Logger: quiet})
		if err != nil {
			t.Fatal(err)
		}
		g.node.Store(n)
		net.Add(id, n)
		nodes[id] = n
		t.Cleanup(n.Stop)
	}
	c := &cluster{t: t, nodes: nodes}

	realLosses := 0
	for round := range wantCommitted {
		for try := 0; ; try++ {
			if try == retriesPerRound {
				t.Fatalf("election %d: the new leader really lost its leadership %d times in a row; the machine is too slow for this test", round, try)
			}
			old := c.waitLeader()
			net.Isolate(old)
			armed.Store(true) // the isolated leader appends nothing, so only a new leader can trip this
			var r gateResult
			select {
			case r = <-result:
			case <-time.After(5 * time.Second):
				t.Fatalf("election %d: no new leader saved its first entry", round)
			}
			net.Heal()
			if r.err == nil {
				break
			}
			if !errors.Is(r.err, ErrLeadershipLost) {
				t.Fatalf("election %d: proposal to the new leader failed: %v", round, r.err)
			}
			if st := r.node.Status(); st.IsLeader() && st.Term == r.term {
				t.Fatalf("election %d: proposal to the new leader failed with %v, but node %d still leads term %d: a false leadership loss",
					round, r.err, st.ID, st.Term)
			}
			realLosses++ // deposed, or a later term: a real loss, so try again
		}
	}
	if realLosses > 0 {
		t.Logf("%d elections committed; %d retried after a real leadership loss", wantCommitted, realLosses)
	}
}

// What a SoftState update does to a proposal waiting on the node, for every
// transition. Winning an election with no known leader leaves it waiting.
// Taking over straight from another leader (the "no leader" step fell
// between two Readies) leaves it waiting only if it was proposed while Raft
// already had this node as leader (local); a forwarded one is failed.
func TestLeadershipTransitions(t *testing.T) {
	const self, other, third = 1, 2, 3
	for _, tc := range []struct {
		name     string
		lead     uint64
		isLeader bool
		local    bool
		ss       *raft.SoftState
		fails    bool
	}{
		{name: "no SoftState", lead: other},
		{name: "candidate with no leader", ss: &raft.SoftState{RaftState: raft.StateCandidate}},
		{name: "none to self", ss: &raft.SoftState{Lead: self, RaftState: raft.StateLeader}},
		{name: "old leader to self, forwarded", lead: other, ss: &raft.SoftState{Lead: self, RaftState: raft.StateLeader}, fails: true},
		{name: "old leader to self, proposed as leader", lead: other, local: true, ss: &raft.SoftState{Lead: self, RaftState: raft.StateLeader}},
		{name: "none to self, proposed as leader", local: true, ss: &raft.SoftState{Lead: self, RaftState: raft.StateLeader}},
		{name: "none to other", ss: &raft.SoftState{Lead: other, RaftState: raft.StateFollower}, fails: true},
		{name: "known leader to none", lead: other, ss: &raft.SoftState{RaftState: raft.StateCandidate}, fails: true},
		{name: "known leader to another", lead: other, ss: &raft.SoftState{Lead: third, RaftState: raft.StateFollower}, fails: true},
		{name: "self steps down to none", lead: self, isLeader: true, ss: &raft.SoftState{RaftState: raft.StateFollower}, fails: true},
		{name: "self deposed by other", lead: self, isLeader: true, ss: &raft.SoftState{Lead: other, RaftState: raft.StateFollower}, fails: true},
		{name: "self deposed by other, proposed as leader", lead: self, isLeader: true, local: true, ss: &raft.SoftState{Lead: other, RaftState: raft.StateFollower}, fails: true},
		{name: "self steps down, proposed as leader", lead: self, isLeader: true, local: true, ss: &raft.SoftState{RaftState: raft.StateFollower}, fails: true},
		{name: "known leader to another, proposed as leader", lead: other, local: true, ss: &raft.SoftState{Lead: third, RaftState: raft.StateFollower}, fails: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			n := &Node{cfg: Config{ID: self}, storage: raft.NewMemoryStorage(), waiters: map[uint64]waiter{},
				lead: tc.lead, isLeader: tc.isLeader}
			_, ch := n.register(nil, tc.local)
			if err := n.apply(applyBatch{softState: tc.ss}); err != nil {
				t.Fatal(err)
			}
			select {
			case out := <-ch:
				if !tc.fails {
					t.Fatalf("waiter failed with %v, want it left waiting", out.err)
				}
				if !errors.Is(out.err, ErrLeadershipLost) {
					t.Fatalf("waiter got %v, want ErrLeadershipLost", out.err)
				}
			default:
				if tc.fails {
					t.Fatal("waiter left waiting, want ErrLeadershipLost")
				}
			}
		})
	}
}

// With no known leader, Propose fails at once instead of waiting inside etcd
// raft until a leader appears (#27). The test waits until the node has also
// applied the SoftState that lost the leader: before that, Propose still
// takes the cached leader and the proposal is failed by failPending instead.
func TestProposeWithNoLeaderFailsFast(t *testing.T) {
	c := newCluster(t, 3)
	old := c.waitLeader()
	c.net.Isolate(old)
	deadline := time.Now().Add(5 * time.Second)
	for c.nodes[old].Status().Leader != raft.None || c.nodes[old].knownLead.Load() != raft.None {
		if time.Now().After(deadline) {
			t.Fatal("isolated leader never gave up leadership")
		}
		time.Sleep(10 * time.Millisecond)
	}
	errc := proposeAsync(c.nodes[old], "no-leader")
	if err := waitErr(t, errc, time.Second); !errors.Is(err, raft.ErrProposalDropped) {
		t.Fatalf("Propose with no leader returned %v, want raft.ErrProposalDropped", err)
	}
}

// A proposal already blocked inside raft.Propose (the leader went away just
// after the check) is released by failPending (#27).
func TestFailPendingReleasesBlockedPropose(t *testing.T) {
	c := newCluster(t, 3)
	old := c.waitLeader()
	n := c.nodes[old]
	c.net.Isolate(old)
	deadline := time.Now().Add(5 * time.Second)
	for n.Status().Leader != raft.None || n.knownLead.Load() != raft.None {
		if time.Now().After(deadline) {
			t.Fatal("isolated leader never gave up leadership")
		}
		time.Sleep(10 * time.Millisecond)
	}
	errc := make(chan error, 1)
	go func() {
		_, err := n.propose(context.Background(), []byte("blocked"), false)
		errc <- err
	}()
	// Wait until it is registered (and so about to block in raft.Propose).
	for deadline := time.Now().Add(time.Second); ; time.Sleep(time.Millisecond) {
		n.mu.Lock()
		waiting := len(n.waiters)
		n.mu.Unlock()
		if waiting > 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("proposal never registered")
		}
	}
	time.Sleep(50 * time.Millisecond) // let it reach raft.Propose
	n.failPending(ErrLeadershipLost, false)
	if err := waitErr(t, errc, time.Second); !errors.Is(err, ErrLeadershipLost) {
		t.Fatalf("blocked proposal returned %v, want ErrLeadershipLost", err)
	}
}

// LeaderSince is when a node first heard of its current leader: after a
// failover, the survivors report a time after the old leader was cut off and
// no later than when they are seen to follow the new one. PrevLeaderHeard is
// when they last heard from the old one: shortly before the cut.
func TestLeaderSinceTimesTheFailover(t *testing.T) {
	c := newCluster(t, 3)
	old := c.waitLeader()
	for id, n := range c.nodes {
		if st := n.Status(); st.Leader == old && st.LeaderSince.IsZero() {
			// The loop may be a Ready behind Raft's own status; wait for it.
			deadline := time.Now().Add(2 * time.Second)
			for n.Status().LeaderSince.IsZero() && time.Now().Before(deadline) {
				time.Sleep(time.Millisecond)
			}
			if n.Status().LeaderSince.IsZero() {
				t.Fatalf("node %d follows %d but reports no LeaderSince", id, old)
			}
		}
	}

	cut := time.Now()
	c.net.Isolate(old)
	lead := c.waitLeader(old)
	for id, n := range c.nodes {
		if id == old {
			continue
		}
		var st Status
		deadline := time.Now().Add(2 * time.Second)
		for {
			st = n.Status()
			if (st.Leader == lead && !st.LeaderSince.IsZero() && !st.LeaderSince.Before(cut)) || time.Now().After(deadline) {
				break
			}
			time.Sleep(time.Millisecond)
		}
		seen := time.Now()
		if st.Leader != lead || st.LeaderSince.Before(cut) || st.LeaderSince.After(seen) {
			t.Fatalf("node %d: leader %d since %v; want leader %d since a time in [%v, %v]", id, st.Leader, st.LeaderSince, lead, cut, seen)
		}
		// It last heard from the old leader just before the cut: heartbeats
		// go every tick.
		if h := st.PrevLeaderHeard; h.IsZero() || h.Before(cut.Add(-time.Second)) || h.After(st.LeaderSince) {
			t.Fatalf("node %d: last heard from leader %d at %v; want shortly before the cut at %v, and before %v", id, old, h, cut, st.LeaderSince)
		}
	}
	c.net.Heal()
}

// LeaderHeard is when a follower last got a message from its current
// leader. With a heartbeat every tick it stays fresh on a connected
// follower, stops moving on one that is cut off, and is zero on the leader.
func TestLeaderHeardStopsWhenCutOff(t *testing.T) {
	c := newCluster(t, 3)
	lead := c.waitLeader()
	if h := c.nodes[lead].Status().LeaderHeard; !h.IsZero() {
		t.Fatalf("the leader reports hearing from its leader at %v", h)
	}
	if got := c.nodes[lead].ElectionTimeout(); got != 100*time.Millisecond {
		t.Fatalf("ElectionTimeout = %v, want 10 ticks of 10ms", got)
	}
	follower := lead%3 + 1
	n := c.nodes[follower]
	fresh := func() time.Time {
		t.Helper()
		deadline := time.Now().Add(2 * time.Second)
		for {
			st := n.Status()
			if st.Leader == lead && time.Since(st.LeaderHeard) < 80*time.Millisecond {
				return st.LeaderHeard
			}
			if time.Now().After(deadline) {
				t.Fatalf("follower %d of leader %d last heard from it at %v", follower, lead, st.LeaderHeard)
			}
			time.Sleep(time.Millisecond)
		}
	}
	first := fresh()
	time.Sleep(30 * time.Millisecond) // three heartbeats
	if second := fresh(); !second.After(first) {
		t.Fatalf("LeaderHeard did not move on a connected follower: %v then %v", first, second)
	}

	c.net.Isolate(follower)
	cut := time.Now()
	time.Sleep(50 * time.Millisecond)
	st := n.Status()
	if st.Leader == lead {
		// A message already on its way may still land just after the cut.
		if st.LeaderHeard.After(cut.Add(20 * time.Millisecond)) {
			t.Fatalf("cut-off follower heard from its leader at %v, %v after the cut", st.LeaderHeard, st.LeaderHeard.Sub(cut))
		}
		if st.LeaderHeard.IsZero() {
			t.Fatal("cut-off follower that still names its leader reports no LeaderHeard")
		}
	}
	// Once it has given up on the leader there is nothing to report.
	deadline := time.Now().Add(5 * time.Second)
	for n.Status().Leader != raft.None {
		if time.Now().After(deadline) {
			t.Fatal("cut-off follower never gave up on its leader")
		}
		time.Sleep(5 * time.Millisecond)
	}
	if h := n.Status().LeaderHeard; !h.IsZero() {
		t.Fatalf("follower with no leader reports LeaderHeard %v", h)
	}
}

// LeaderHeard is a time on the monotonic clock: the staleness of a follower
// read is measured against it, and a wall clock that is stepped back must
// not make a follower that is cut off look fresh. A time rebuilt from Unix
// nanoseconds has no monotonic reading; this one has, so time.Since is the
// time that really passed. The wall-clock stamps that other nodes' are
// compared with stay as they were.
func TestLeaderHeardIsMonotonic(t *testing.T) {
	c := newCluster(t, 3)
	lead := c.waitLeader()
	n := c.nodes[lead%3+1]
	var st Status
	deadline := time.Now().Add(2 * time.Second)
	for {
		st = n.Status()
		if st.Leader == lead && !st.LeaderHeard.IsZero() {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("follower never reported LeaderHeard: %+v", st)
		}
		time.Sleep(time.Millisecond)
	}
	// time.Time prints its monotonic reading as "m=+1.5" when it has one.
	if s := st.LeaderHeard.String(); !strings.Contains(s, " m=") {
		t.Fatalf("LeaderHeard %q has no monotonic clock reading", s)
	}
	// Stripping it (Round(0)) is what rebuilding the time from Unix
	// nanoseconds did: the result is the same instant on the wall clock.
	if wall := st.LeaderHeard.Round(0); strings.Contains(wall.String(), " m=") || !wall.Equal(st.LeaderHeard) {
		t.Fatalf("wall-clock form %q of %q", wall, st.LeaderHeard)
	}
	if since := time.Since(st.LeaderHeard); since < 0 || since > 2*time.Second {
		t.Fatalf("time since LeaderHeard: %v", since)
	}
	// It is measured from the node's start, on that clock.
	if d := st.LeaderHeard.Sub(n.started); d <= 0 {
		t.Fatalf("LeaderHeard is %v after the node's start", d)
	}

	// The stamps for comparing across nodes are wall-clock times, as before.
	c.net.Isolate(lead)
	next := c.waitLeader(lead)
	deadline = time.Now().Add(2 * time.Second)
	for {
		st = c.nodes[next].Status()
		if !st.PrevLeaderHeard.IsZero() || time.Now().After(deadline) {
			break
		}
		time.Sleep(time.Millisecond)
	}
	for id, node := range c.nodes {
		if id == lead {
			continue
		}
		s := node.Status()
		if strings.Contains(s.PrevLeaderHeard.String(), " m=") || strings.Contains(s.LeaderSince.String(), " m=") {
			t.Fatalf("node %d: PrevLeaderHeard %q and LeaderSince %q should be wall-clock stamps", id, s.PrevLeaderHeard, s.LeaderSince)
		}
	}
}
