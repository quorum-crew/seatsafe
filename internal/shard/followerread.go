package shard

import (
	"context"
	"time"

	"github.com/quorum-crew/seatsafe/internal/raftnode"
)

// DefaultFollowerReadMaxLag is how many committed entries a follower may
// still have to apply and yet answer a browse.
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
// leader. But a follower that is cut off from its leader, or far behind it,
// must not go on answering from a state that gets older and older. So a
// follower answers only while every one of these holds:
//
//   - it knows a leader;
//   - it heard from that leader within MaxStaleness (a leader sends a
//     heartbeat every tick, so a healthy follower heard a moment ago);
//   - it has applied all but MaxLag of the entries it knows are committed;
//   - the shard is seeded (before that it has no seats to list).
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
	// MaxLag is how far the follower's applied index may be behind the
	// commit index it knows. Zero means DefaultFollowerReadMaxLag.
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
