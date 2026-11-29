package shard

import (
	"context"
	"time"

	"github.com/quorum-crew/seatsafe/internal/raftnode"
)

// DefaultFollowerReadMaxLag is how many entries a follower may know to be
// committed and not have applied yet, and still answer a browse.
const DefaultFollowerReadMaxLag = 1000

// Results of a browse that reached a follower with follower reads on: the
// values of seatsafe_follower_reads_total's result label.
const (
	ReadServed          = "served"
	ReadRefusedNoLeader = "refused_no_leader"
	ReadRefusedStale    = "refused_stale"
	ReadRefusedLag      = "refused_lag"
	ReadRefusedUnseeded = "refused_unseeded"
)

// FollowerReadResults lists every result, so the series can start at 0.
var FollowerReadResults = []string{ReadServed, ReadRefusedNoLeader, ReadRefusedStale, ReadRefusedLag, ReadRefusedUnseeded}

// FollowerReads lets a follower answer ListAvailable from its own state.
//
// A browse may be stale: the booking that follows it is checked by the
// leader. But a follower that is cut off from its leader must not go on
// answering from a state that gets older and older. So a follower answers
// only while every one of these holds:
//
//   - it knows a leader;
//   - it heard from that leader within MaxStaleness (a leader sends a
//     heartbeat every tick, so a healthy follower heard a moment ago);
//   - its apply backlog is at most MaxLag: the entries it knows are
//     committed and has not applied yet;
//   - the shard is seeded (before that it has no seats to list).
//
// What the two bounds do and do not say. The time rule is the one that
// bounds staleness: a follower that stops hearing from its leader stops
// answering within MaxStaleness. The lag rule only bounds the backlog
// between what the follower knows is committed and what it has applied. It
// does not say how far the follower is behind the leader: a leader tells a
// follower a commit index no higher than what that follower already has
// (etcd raft sends min(match, commit)), so a follower that is still
// catching up after a restart, or whose acknowledgements are lost on the
// way back (a one-way partition), hears from its leader, has no backlog of
// its own, and answers from a state that is older than either bound
// suggests, until it has caught up. That is acceptable for a browse and
// would not be for anything else.
//
// Otherwise, and always when Enabled is false, it answers as it does for a
// write: FAILED_PRECONDITION with the leader's address in the trailer, or
// UNAVAILABLE when it knows no leader. The caller then asks the leader.
// The leader itself always answers.
type FollowerReads struct {
	Enabled bool
	// MaxStaleness is how long ago the follower may last have heard from
	// its leader. Zero means the node's election timeout: a follower that
	// has not heard for that long may already have been left behind by a
	// new leader.
	MaxStaleness time.Duration
	// MaxLag is the largest apply backlog: how far the follower's applied
	// index may be behind the commit index it knows, which is not the
	// leader's (see above). Zero means DefaultFollowerReadMaxLag.
	MaxLag uint64
	// Count, if set, is called with the result of every browse that reached
	// this node as a follower while Enabled.
	Count func(result string)
}

// followerRead applies the rules to one browse on a node that is not the
// leader and returns the result label.
func followerRead(st raftnode.Status, seeded bool, now time.Time, maxStaleness time.Duration, maxLag uint64) string {
	switch {
	case st.Leader == 0:
		return ReadRefusedNoLeader
	// Both times carry the monotonic clock's reading (Status.LeaderHeard,
	// and time.Now for now), so Sub is the time that really passed, also
	// when the wall clock was stepped in between.
	case st.LeaderHeard.IsZero() || now.Sub(st.LeaderHeard) > maxStaleness:
		return ReadRefusedStale
	case st.Commit > st.Applied && st.Commit-st.Applied > maxLag:
		return ReadRefusedLag
	case !seeded:
		return ReadRefusedUnseeded
	}
	return ReadServed
}

// SetFollowerReads sets the follower-read rules. Call it before Register.
func (s *Service) SetFollowerReads(cfg FollowerReads) {
	if cfg.MaxStaleness <= 0 {
		cfg.MaxStaleness = s.node.ElectionTimeout()
	}
	if cfg.MaxLag == 0 {
		cfg.MaxLag = DefaultFollowerReadMaxLag
	}
	s.reads = cfg
}

// allowRead decides whether this node answers a browse: the leader always,
// a follower only under the FollowerReads rules. A refusal is the same
// answer a write gets from a node that is not the leader.
func (s *Service) allowRead(ctx context.Context) error {
	st := s.node.Status()
	if st.IsLeader() {
		return nil
	}
	if s.reads.Enabled {
		res := followerRead(st, Seeded(s.sm), s.now(), s.reads.MaxStaleness, s.reads.MaxLag)
		if s.reads.Count != nil {
			s.reads.Count(res)
		}
		if res == ReadServed {
			return nil
		}
	}
	return s.notLeader(ctx, st)
}
