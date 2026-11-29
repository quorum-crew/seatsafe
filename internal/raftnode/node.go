// Package raftnode runs one member of a Raft group on top of etcd raft.
//
// It is generic over the state machine: log entries are opaque bytes, and the
// shard groups (seatsm) and the coordinator group plug in their own
// StateMachine. The node runs the Ready loop (persist, send, advance) and a
// separate apply goroutine, and lets callers propose an entry and wait for the
// result its apply produced.
//
// Two things in the loop do not wait for the local write (handleReady): a
// leader sends a Ready's appends before it persists them, so the followers
// write in parallel with it, and committed entries that are already on this
// node's disk are applied before the Ready's own write. Config can turn
// either off; with both off the loop runs persist, send, apply for every
// Ready.
package raftnode

import (
	"cmp"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"log"
	"math/rand/v2"
	"os"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
)

// StateMachine is applied to committed entries in log order, from a single
// goroutine (the node's apply goroutine, never the Raft loop). Apply must be
// deterministic: the same entries in the same order
// must produce the same state and the same results on every replica, so it
// must not read clocks, use randomness, or depend on map iteration order.
type StateMachine interface {
	// Apply applies one committed entry and returns the result that the
	// proposer, if it is waiting on this node, receives from Propose.
	Apply(index uint64, data []byte) any
	// Snapshot serializes the full state at the last applied entry. It is
	// called from the apply goroutine, so applying waits for it (heartbeats
	// and elections do not). A state machine whose snapshots are slow should
	// also implement SnapshotCapturer.
	Snapshot() ([]byte, error)
	// Restore replaces the full state with a snapshot.
	Restore(data []byte) error
}

// SnapshotCapturer is an optional StateMachine method for state machines
// whose snapshots take long to encode. CaptureSnapshot is called on the apply
// goroutine and should be cheap (a copy of the state); the function it
// returns encodes that copy and runs on another goroutine while applying
// continues. It must return what Snapshot would have at the capture.
type SnapshotCapturer interface {
	CaptureSnapshot() func() ([]byte, error)
}

// LogStore persists what Raft needs to survive a restart. raftstore.Pebble
// implements it.
type LogStore interface {
	// Save writes one Ready's HardState, entries and snapshot in one batch.
	// mustSync is raft.Ready.MustSync: when true (and whenever there is a
	// snapshot) the batch must be durable (fsynced) before Save returns.
	Save(hs raftpb.HardState, ents []raftpb.Entry, snap raftpb.Snapshot, mustSync bool) error
	// Load returns everything saved so far; empty for a fresh store. Entries
	// are only those after the snapshot.
	Load() (raftpb.HardState, raftpb.Snapshot, []raftpb.Entry, error)
	// SaveSnapshot durably stores a snapshot this node took of its own state
	// and drops log entries up to and including compactTo (0 = keep all).
	// Entries after the snapshot are kept. It is called off the Raft loop,
	// concurrently with Save, must not hold Save up while it syncs, and must
	// ignore a snapshot older than one Save already stored.
	SaveSnapshot(snap raftpb.Snapshot, compactTo uint64) error
}

// Transport delivers outgoing Raft messages to peers. Send must not block for
// long. It may drop messages; Raft retransmits.
type Transport interface {
	Send(msgs []raftpb.Message)
}

// Config configures a Node.
type Config struct {
	ID        uint64   // this node's Raft ID (1..N within its group)
	Peers     []uint64 // every member's ID, including ID
	SM        StateMachine
	Transport Transport
	Store     LogStore // nil = keep the log in memory only (tests)

	TickInterval   time.Duration // default 100ms
	ElectionTicks  int           // default 10, so elections after ~1s
	HeartbeatTicks int           // default 1
	Logger         raft.Logger   // default: a stderr logger (etcd raft's own default for Raft itself)

	// SnapshotEntries is how many entries may be applied after the last
	// snapshot before the node takes a new one and compacts its log.
	SnapshotEntries uint64 // default DefaultSnapshotEntries; Start always sets it
	// CatchUpEntries is how many entries before the snapshot are kept after
	// compaction, so a follower that is only slightly behind can catch up
	// from the log instead of needing the whole snapshot.
	CatchUpEntries uint64 // default DefaultCatchUpEntries

	// The two changes to the Ready loop's order (handleReady), on unless
	// turned off here. With both off the loop persists, then sends, then
	// applies, for every Ready.
	//
	// DisableLeaderSendFirst makes a leader send its appends and heartbeats
	// only after its own Save, like any other node.
	DisableLeaderSendFirst bool
	// DisableEarlyApply makes every committed entry wait for its Ready's
	// Save, including entries persisted by earlier Readies.
	DisableEarlyApply bool
}

// Snapshot defaults, as etcd's (SnapshotCount 100,000, catch-up 5,000). At
// benchmark load a shard applies about 5,000 entries a second, so 10,000 meant
// a snapshot of a 334k-seat shard every 2 s.
const (
	DefaultSnapshotEntries = 100000
	DefaultCatchUpEntries  = 5000
)

// ErrStopped is returned for calls on a node that has been stopped.
var ErrStopped = errors.New("raftnode: stopped")

// ErrLeadershipLost is returned by Propose when the group's leader changed (or
// this node stopped being leader) before the proposal was applied here. The
// entry may or may not commit later, so callers retry with the same request ID
// and let the state machine's dedup sort it out.
var ErrLeadershipLost = errors.New("raftnode: leadership changed before the proposal was applied")

// Status is a point-in-time view of the node.
type Status struct {
	ID        uint64
	Leader    uint64 // 0 = no known leader
	Term      uint64
	Role      raft.StateType
	LastIndex uint64 // index of the last entry in this node's log
	// SnapshotIndex is the index of this node's newest snapshot (0 = none).
	SnapshotIndex uint64
	Commit        uint64
	Applied       uint64
	// LeaderSince is when this node learned of its current leader: the
	// Ready that first named it. Zero when no leader is known. Chaos runs
	// read it to time a failover without polling.
	LeaderSince time.Time
	// LeaderHeard is when this node last received a message from its
	// current leader. Zero when no leader is known, on the leader itself,
	// and until the first message after the node learned of the leader. A
	// leader sends a heartbeat every HeartbeatTicks, so a follower that has
	// not heard for an election timeout may be cut off, and its state may
	// be behind by more than it can tell. Follower reads check it.
	//
	// It carries the monotonic clock's reading: time.Since(LeaderHeard),
	// or now.Sub(LeaderHeard) with a now from time.Now, is the time that
	// really passed, whatever was done to the wall clock meanwhile. Do not
	// send it anywhere or compare it across nodes; PrevLeaderHeard and
	// LeaderSince are the wall-clock stamps for that.
	LeaderHeard time.Time
	// PrevLeaderHeard is when this node last received a message from its
	// previous leader, before it lost or replaced it. With a heartbeat
	// every tick, it is when that leader went away, to within a tick: a
	// failover is from it to LeaderSince. Zero if there was none.
	PrevLeaderHeard time.Time

	// Followers is filled on the leader only: how far each follower's log
	// has caught up. Used for replication-lag metrics.
	Followers []FollowerProgress
}

// FollowerProgress is the leader's view of one follower.
type FollowerProgress struct {
	ID           uint64
	Match        uint64 // highest log index known to be on that follower
	RecentActive bool   // heard from within the last election timeout
}

// IsLeader reports whether the node was leader when the status was taken.
func (s Status) IsLeader() bool { return s.Role == raft.StateLeader }

// Node is one member of a Raft group.
type Node struct {
	cfg     Config
	log     raft.Logger
	raft    raft.Node
	storage *raft.MemoryStorage
	applied atomic.Uint64
	applyq  applyQueue

	mu      sync.Mutex
	waiters map[uint64]waiter

	// Owned by the apply goroutine: the leader and role from the last
	// SoftState it processed.
	lead     uint64
	isLeader bool
	// knownLead is lead for Propose to read without a round trip to the
	// Raft goroutine. Written by the apply goroutine before it fails
	// pending proposals for that SoftState.
	knownLead atomic.Uint64
	// Owned by the apply goroutine: the current membership (for snapshot
	// metadata).
	confState raftpb.ConfState
	// The index of the newest snapshot, own or received. Raised by the
	// apply goroutine and the snapshot goroutine, never lowered.
	snapIndex atomic.Uint64
	// snapshotting is set while a snapshot goroutine runs (one at a time);
	// snapshots waits for it at Stop.
	snapshotting atomic.Bool
	snapshots    sync.WaitGroup

	// Owned by the Raft loop. leading is whether this node is leader as of
	// the last SoftState a Ready carried; hardState is the last HardState
	// persisted (loaded at a restart).
	leading   bool
	hardState raftpb.HardState
	// loopLead is the leader the last SoftState named, owned by the Raft
	// loop. sinceLead and leaderSince are that leader and when it was first
	// named (UnixNano), for Status to read.
	loopLead    uint64
	sinceLead   atomic.Uint64
	leaderSince atomic.Int64
	// started is when the node was started, with the monotonic clock's
	// reading. heardMono is when Step last got a message from the current
	// leader, as nanoseconds after started (0 = not yet): a time on the
	// monotonic clock, for Status.LeaderHeard and the staleness check of
	// follower reads, which a step of the wall clock must not fool.
	started   time.Time
	heardMono atomic.Int64
	// stepLead is loopLead for Step to read; heard is when Step last got a
	// message from it on the wall clock (other nodes' stamps are compared
	// with it), and prevHeard what heard was when the loop moved
	// off that leader (UnixNano, 0 = never).
	stepLead  atomic.Uint64
	heard     atomic.Int64
	prevHeard atomic.Int64

	stop     chan struct{}
	done     chan struct{}
	stopOnce sync.Once
}

// Start starts a group member. If cfg.Store already holds a log, the node
// restarts from it: the state machine is rebuilt by replaying the snapshot and
// committed entries, so it must start out empty. Otherwise it joins a fresh
// group of cfg.Peers.
func Start(cfg Config) (*Node, error) {
	switch {
	case cfg.ID == 0:
		return nil, errors.New("raftnode: ID must be > 0")
	case !slices.Contains(cfg.Peers, cfg.ID):
		return nil, fmt.Errorf("raftnode: Peers %v must include ID %d", cfg.Peers, cfg.ID)
	case cfg.SM == nil:
		return nil, errors.New("raftnode: SM is required")
	case cfg.Transport == nil:
		return nil, errors.New("raftnode: Transport is required")
	}
	if cfg.TickInterval == 0 {
		cfg.TickInterval = 100 * time.Millisecond
	}
	if cfg.ElectionTicks == 0 {
		cfg.ElectionTicks = 10
	}
	if cfg.HeartbeatTicks == 0 {
		cfg.HeartbeatTicks = 1
	}
	if cfg.SnapshotEntries == 0 {
		cfg.SnapshotEntries = DefaultSnapshotEntries
	}
	if cfg.CatchUpEntries == 0 {
		cfg.CatchUpEntries = DefaultCatchUpEntries
	}

	storage := raft.NewMemoryStorage()
	rc := &raft.Config{
		ID:              cfg.ID,
		ElectionTick:    cfg.ElectionTicks,
		HeartbeatTick:   cfg.HeartbeatTicks,
		Storage:         storage,
		MaxSizePerMsg:   1 << 20,
		MaxInflightMsgs: 256,
		CheckQuorum:     true, // a leader cut off from a majority steps down
		PreVote:         true, // a partitioned node rejoining doesn't force an election
		Logger:          cfg.Logger,
	}
	peers := make([]raft.Peer, len(cfg.Peers))
	for i, id := range cfg.Peers {
		peers[i] = raft.Peer{ID: id}
	}

	n := &Node{
		cfg:     cfg,
		log:     cfg.Logger,
		storage: storage,
		waiters: make(map[uint64]waiter),
		started: time.Now(),
		stop:    make(chan struct{}),
		done:    make(chan struct{}),
	}
	if n.log == nil {
		n.log = &raft.DefaultLogger{Logger: log.New(os.Stderr, "raftnode ", log.LstdFlags)}
	}
	n.applyq.ready = make(chan struct{}, 1)
	restart, err := n.loadState(rc)
	if err != nil {
		return nil, err
	}
	if restart {
		n.raft = raft.RestartNode(rc)
	} else {
		n.raft = raft.StartNode(rc, peers)
	}
	go n.run()
	return n, nil
}

// loadState fills the in-memory Raft storage from cfg.Store and reports
// whether there was anything to restart from.
func (n *Node) loadState(rc *raft.Config) (bool, error) {
	if n.cfg.Store == nil {
		return false, nil
	}
	hs, snap, ents, err := n.cfg.Store.Load()
	if err != nil {
		return false, err
	}
	if raft.IsEmptyHardState(hs) && raft.IsEmptySnap(snap) && len(ents) == 0 {
		return false, nil
	}
	if !raft.IsEmptySnap(snap) {
		if err := n.storage.ApplySnapshot(snap); err != nil {
			return false, fmt.Errorf("raftnode: load snapshot: %w", err)
		}
		if err := n.cfg.SM.Restore(snap.Data); err != nil {
			return false, fmt.Errorf("raftnode: restore state machine: %w", err)
		}
		n.applied.Store(snap.Metadata.Index)
		n.confState = snap.Metadata.ConfState
		n.snapIndex.Store(snap.Metadata.Index)
	}
	// A snapshot only ever covers committed entries, so its index is a lower
	// bound on the commit index. Raise a saved commit index that is below it:
	// raft panics at restart when Commit < the snapshot index (#51). Pebble's
	// WAL already makes that unreachable (the snapshot's synced write covers
	// the earlier HardState writes); this guard does not depend on it.
	if !raft.IsEmptyHardState(hs) && !raft.IsEmptySnap(snap) && hs.Commit < snap.Metadata.Index {
		n.log.Warningf("raftnode: saved commit index %d is below the snapshot index %d; using %d",
			hs.Commit, snap.Metadata.Index, snap.Metadata.Index)
		hs.Commit = snap.Metadata.Index
	}
	if err := n.storage.SetHardState(hs); err != nil {
		return false, fmt.Errorf("raftnode: load hard state: %w", err)
	}
	n.hardState = hs
	if err := n.storage.Append(ents); err != nil {
		return false, fmt.Errorf("raftnode: load entries: %w", err)
	}
	// The state machine starts empty (or at the snapshot), so ask Raft to
	// hand back every committed entry after it.
	rc.Applied = snap.Metadata.Index
	return true, nil
}

// run is the Raft loop. It only persists, sends and hands committed work to
// the apply goroutine, so a slow apply or snapshot never delays heartbeats
// or votes: a 2 s snapshot on the loop would cost the group its leader.
//
// Advance comes after handleReady has persisted the Ready. That is what
// makes a leader count its own copy of an entry only once it is on its disk:
// etcd raft steps the leader's acknowledgement of its own entries at Advance.
func (n *Node) run() {
	defer close(n.done)
	applied := make(chan struct{})
	go n.applyLoop(applied)
	defer func() {
		n.applyq.close()
		<-applied
		n.snapshots.Wait() // the caller may close the store once Stop returns
	}()

	ticker := time.NewTicker(n.cfg.TickInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			n.raft.Tick()
		case rd := <-n.raft.Ready():
			b, err := n.handleReady(rd)
			if err != nil {
				// Continuing after a failed persist could make this replica
				// diverge, so stop hard, as etcd does.
				panic(fmt.Sprintf("raftnode %d: %v", n.cfg.ID, err))
			}
			n.applyq.push(b)
			if b.done != nil {
				<-b.done
			}
			n.raft.Advance()
		case <-n.stop:
			n.raft.Stop()
			return
		}
	}
}

// applyBatch is a part of one Ready that the apply goroutine handles, in the
// order the loop pushed them. A Ready gives one batch after its Save and, if
// some of its committed entries were on disk already, one before it.
type applyBatch struct {
	snap      raftpb.Snapshot // received from the leader: restore before entries
	entries   []raftpb.Entry  // committed entries, in log order
	softState *raft.SoftState // leadership as of this Ready, or nil
	// early marks the batch pushed before its Ready's Save. It has entries
	// only, all of them persisted by earlier Readies, and it never starts a
	// snapshot: the commit index that covers its entries is not on disk yet.
	early bool
	// done is closed once the batch is applied, for a batch the loop must
	// wait for before Advance: one with a membership change, so Raft sees the
	// new configuration before it hands out more work.
	done chan struct{}
}

// handleReady does everything one Ready asks for except the applying, which
// it hands to the apply goroutine: it returns the batch to push once the
// Ready is on disk.
//
// The order is etcd raft's contract (persist, then send, then apply) with the
// two exceptions the contract allows, both of which etcd's own server makes:
//
//   - A leader sends its messages before it persists, so its followers write
//     the new entries while it does (Raft thesis 10.2.1). The leader still
//     counts itself towards the quorum only once its own write is done: etcd
//     raft delivers a leader's acknowledgement of its own entries at Advance,
//     which the loop calls after Save. See sendFirst.
//   - Committed entries that are already on this node's disk are applied
//     without waiting for this Ready's Save, which is for other entries. See
//     splitCommitted.
//
// Config.DisableLeaderSendFirst and Config.DisableEarlyApply turn off the
// first and the second; with both set, every Ready is persisted, then sent,
// then applied.
func (n *Node) handleReady(rd raft.Ready) (applyBatch, error) {
	if rd.SoftState != nil {
		n.leading = rd.SoftState.RaftState == raft.StateLeader
		n.noteLeader(rd.SoftState.Lead, time.Now())
	}
	first, rest := n.sendFirst(rd)
	early, late := n.splitCommitted(rd)

	// 1. As leader: replicate in parallel with the local write.
	if len(first) > 0 {
		n.cfg.Transport.Send(first)
	}

	// 2. Apply what is committed and already persisted here.
	if len(early) > 0 {
		n.applyq.push(applyBatch{entries: early, early: true})
	}

	// 3. Persist: one batch, fsynced when rd.MustSync (new entries, a term
	//    or vote change) or a snapshot needs it, then the in-memory copy Raft
	//    reads from.
	if n.cfg.Store != nil {
		if err := n.cfg.Store.Save(rd.HardState, rd.Entries, rd.Snapshot, rd.MustSync); err != nil {
			return applyBatch{}, fmt.Errorf("persist: %w", err)
		}
	}
	if !raft.IsEmptySnap(rd.Snapshot) {
		if err := n.storage.ApplySnapshot(rd.Snapshot); err != nil {
			return applyBatch{}, fmt.Errorf("apply snapshot to storage: %w", err)
		}
	}
	if !raft.IsEmptyHardState(rd.HardState) {
		if err := n.storage.SetHardState(rd.HardState); err != nil {
			return applyBatch{}, fmt.Errorf("set hard state: %w", err)
		}
		n.hardState = rd.HardState
	}
	if err := n.storage.Append(rd.Entries); err != nil {
		return applyBatch{}, fmt.Errorf("append entries: %w", err)
	}

	// 4. Send what had to wait for the write: everything on a follower or
	//    candidate, and on a leader snapshots and the answers to other
	//    nodes' appends and votes.
	if len(rest) > 0 {
		n.cfg.Transport.Send(rest)
	}

	// 5. Hand the rest to the apply goroutine.
	b := applyBatch{snap: rd.Snapshot, entries: late}
	if rd.SoftState != nil {
		ss := *rd.SoftState
		b.softState = &ss
	}
	if slices.ContainsFunc(b.entries, isConfChange) {
		b.done = make(chan struct{})
	}
	return b, nil
}

// sendFirst splits a Ready's messages into those to send before its Save and
// those to send after it.
//
// Only a leader sends anything first, and only what etcd raft itself lets
// out before the local write: its appends and heartbeats. Everything keeps
// the order persist, then send when:
//
//   - this node is not the leader as of this Ready (rd.SoftState, or the last
//     one seen): a follower's acknowledgement and a vote promise that
//     something is on disk;
//   - the Ready changes the term or the vote: no message may go out before
//     those are durable;
//   - the Ready carries a snapshot to install.
//
// On a leader, snapshot messages still go after the Save, and so do
// MsgAppResp, MsgVoteResp and MsgPreVoteResp, the three kinds etcd raft
// holds back until the local write is durable (raft.send).
func (n *Node) sendFirst(rd raft.Ready) (first, rest []raftpb.Message) {
	if n.cfg.DisableLeaderSendFirst || len(rd.Messages) == 0 || !n.leading || !raft.IsEmptySnap(rd.Snapshot) {
		return nil, rd.Messages
	}
	if hs := rd.HardState; !raft.IsEmptyHardState(hs) && (hs.Term != n.hardState.Term || hs.Vote != n.hardState.Vote) {
		return nil, rd.Messages
	}
	for _, m := range rd.Messages {
		switch m.Type {
		case raftpb.MsgSnap, raftpb.MsgAppResp, raftpb.MsgVoteResp, raftpb.MsgPreVoteResp:
			rest = append(rest, m)
		default:
			first = append(first, m)
		}
	}
	return first, rest
}

// splitCommitted splits a Ready's committed entries into those that may be
// applied before its Save (early) and those that must wait for it (late).
//
// An entry may go early only if it is already on this node's disk: its index
// is at most the last index persisted by earlier Readies, and below the
// first entry this Ready writes (a Ready that rewrites a conflicting tail
// can commit the new entry at an index the old log also had). Everything
// waits for the Save when the Ready carries a snapshot, which must be
// restored first, or a configuration change, which the loop waits for.
func (n *Node) splitCommitted(rd raft.Ready) (early, late []raftpb.Entry) {
	ents := rd.CommittedEntries
	if n.cfg.DisableEarlyApply || len(ents) == 0 || !raft.IsEmptySnap(rd.Snapshot) || slices.ContainsFunc(ents, isConfChange) {
		return nil, ents
	}
	persisted, err := n.storage.LastIndex() // also the store's last index: the two are written together
	if err != nil {
		return nil, ents
	}
	if len(rd.Entries) > 0 {
		persisted = min(persisted, rd.Entries[0].Index-1)
	}
	i := 0
	for i < len(ents) && ents[i].Index <= persisted {
		i++
	}
	return ents[:i:i], ents[i:]
}

func isConfChange(e raftpb.Entry) bool {
	return e.Type == raftpb.EntryConfChange || e.Type == raftpb.EntryConfChangeV2
}

// applyLoop applies batches in order until the queue is closed. Batches still
// queued at Stop are dropped: they are committed and on disk, so a restart
// replays them.
func (n *Node) applyLoop(exited chan<- struct{}) {
	defer close(exited)
	for {
		b, ok := n.applyq.pop()
		if !ok {
			return
		}
		if err := n.apply(b); err != nil {
			// A replica that failed to apply an entry has diverged.
			panic(fmt.Sprintf("raftnode %d: %v", n.cfg.ID, err))
		}
	}
}

// apply restores a received snapshot, applies committed entries in order,
// takes a snapshot if one is due, and then acts on a leadership change.
func (n *Node) apply(b applyBatch) error {
	if b.done != nil {
		defer close(b.done)
	}
	if !raft.IsEmptySnap(b.snap) {
		start := time.Now()
		if err := n.cfg.SM.Restore(b.snap.Data); err != nil {
			return fmt.Errorf("restore state machine: %w", err)
		}
		n.applied.Store(b.snap.Metadata.Index)
		n.confState = b.snap.Metadata.ConfState
		raiseTo(&n.snapIndex, b.snap.Metadata.Index)
		n.log.Infof("raftnode %d: restored snapshot at index %d (%d bytes) in %v",
			n.cfg.ID, b.snap.Metadata.Index, len(b.snap.Data), time.Since(start).Round(time.Millisecond))
	}

	for _, e := range b.entries {
		switch e.Type {
		case raftpb.EntryNormal:
			if len(e.Data) == 0 {
				break // the empty entry a new leader appends
			}
			id, payload, err := decode(e.Data)
			if err != nil {
				return fmt.Errorf("entry %d: %w", e.Index, err)
			}
			n.deliver(id, n.cfg.SM.Apply(e.Index, payload))
		case raftpb.EntryConfChange:
			var cc raftpb.ConfChange
			if err := cc.Unmarshal(e.Data); err != nil {
				return fmt.Errorf("entry %d: conf change: %w", e.Index, err)
			}
			n.confState = *n.raft.ApplyConfChange(cc)
		case raftpb.EntryConfChangeV2:
			var cc raftpb.ConfChangeV2
			if err := cc.Unmarshal(e.Data); err != nil {
				return fmt.Errorf("entry %d: conf change v2: %w", e.Index, err)
			}
			n.confState = *n.raft.ApplyConfChange(cc)
		}
		n.applied.Store(e.Index)
	}

	// Snapshot and compact once enough entries have been applied. Not after
	// an early batch: a snapshot at index i must not reach the disk before
	// the HardState whose commit index covers i, or a restart would find a
	// snapshot ahead of the commit index. The batch pushed after the Save
	// follows right behind and takes the snapshot.
	if !b.early {
		if err := n.maybeSnapshot(); err != nil {
			return fmt.Errorf("snapshot: %w", err)
		}
	}

	// A leadership change after applying, so results committed in this
	// Ready still reach their callers: anything still waiting may never
	// commit, so fail it now instead of letting it wait for its deadline.
	if fail, keepLocal := n.leadershipChanged(b.softState); fail {
		n.failPending(ErrLeadershipLost, keepLocal)
	}
	return nil
}

// maybeSnapshot starts a snapshot once SnapshotEntries entries have been
// applied since the last one. It runs on the apply goroutine right after
// applying a batch whose Ready is on disk, so the state it captures matches
// the applied index exactly and that index is persisted and committed. Only
// the capture happens here (all of Snapshot, for a state machine without
// SnapshotCapturer); encoding, storing and compacting run on a separate
// goroutine, one snapshot at a time, while applying continues.
func (n *Node) maybeSnapshot() error {
	if n.cfg.SnapshotEntries == 0 {
		return nil // only a Node built without Start, in tests
	}
	applied := n.applied.Load()
	if applied-n.snapIndex.Load() < n.cfg.SnapshotEntries || n.snapshotting.Load() {
		return nil
	}
	// Never record an applied index above the last index persisted here.
	// Entries are applied early only when they are on disk, and this runs
	// after the Ready's Save, so it always holds; if it ever did not, a
	// later batch takes the snapshot. Without early apply nothing is applied
	// before its Save, and the check is skipped.
	if !n.cfg.DisableEarlyApply {
		if last, err := n.storage.LastIndex(); err != nil || applied > last {
			return nil
		}
	}
	start := time.Now()
	var encode func() ([]byte, error)
	if c, ok := n.cfg.SM.(SnapshotCapturer); ok {
		encode = c.CaptureSnapshot()
	} else {
		data, err := n.cfg.SM.Snapshot()
		if err != nil {
			return err
		}
		encode = func() ([]byte, error) { return data, nil }
	}
	captured := time.Since(start)
	cs := n.confState // a copy: the apply goroutine owns n.confState

	n.snapshotting.Store(true)
	n.snapshots.Add(1)
	go func() {
		defer n.snapshots.Done()
		defer n.snapshotting.Store(false)
		if err := n.saveSnapshot(applied, cs, encode, captured); err != nil {
			// Same as an apply failure: this replica can no longer be trusted.
			panic(fmt.Sprintf("raftnode %d: snapshot: %v", n.cfg.ID, err))
		}
	}()
	return nil
}

// saveSnapshot encodes a captured state, stores it as the snapshot at
// applied, and compacts the log, keeping CatchUpEntries entries before it,
// logging how long each step took.
//
// The Raft loop and the apply goroutine keep running meanwhile and may
// install a newer snapshot from the leader; then CreateSnapshot reports
// ErrSnapOutOfDate, or the store ignores this older one, and nothing is lost.
func (n *Node) saveSnapshot(applied uint64, cs raftpb.ConfState, encode func() ([]byte, error), captured time.Duration) error {
	start := time.Now()
	data, err := encode()
	if err != nil {
		return err
	}
	encoded := time.Since(start)
	snap, err := n.storage.CreateSnapshot(applied, &cs, data)
	if errors.Is(err, raft.ErrSnapOutOfDate) {
		return nil
	}
	if err != nil {
		return err
	}
	var compactTo uint64
	if applied > n.cfg.CatchUpEntries {
		compactTo = applied - n.cfg.CatchUpEntries
	}
	// Durable first: only then may entries be dropped.
	saveStart := time.Now()
	if n.cfg.Store != nil {
		if err := n.cfg.Store.SaveSnapshot(snap, compactTo); err != nil {
			return err
		}
	}
	saved := time.Since(saveStart)
	if compactTo > 0 {
		if err := n.storage.Compact(compactTo); err != nil && !errors.Is(err, raft.ErrCompacted) {
			return err
		}
	}
	raiseTo(&n.snapIndex, applied)
	n.log.Infof("raftnode %d: snapshot at index %d: %d bytes, capture %v (apply waited), encode %v, persist %v, log compacted through %d",
		n.cfg.ID, applied, len(data), captured.Round(time.Millisecond), encoded.Round(time.Millisecond), saved.Round(time.Millisecond), compactTo)
	return nil
}

// raiseTo sets v to x unless v is already at least x.
func raiseTo(v *atomic.Uint64, x uint64) {
	for {
		old := v.Load()
		if old >= x || v.CompareAndSwap(old, x) {
			return
		}
	}
}

// noteLeader records when the Raft loop first saw lead as the leader.
func (n *Node) noteLeader(lead uint64, now time.Time) {
	if lead == n.loopLead {
		return
	}
	if n.loopLead != raft.None {
		n.prevHeard.Store(n.heard.Load())
	}
	n.loopLead = lead
	n.leaderSince.Store(now.UnixNano())
	n.sinceLead.Store(lead)
	n.heard.Store(0)
	n.heardMono.Store(0)
	n.stepLead.Store(lead)
}

// leadershipChanged records a SoftState change and reports whether pending
// proposals should be failed (the known leader changed, or this node stopped
// being leader) and, if so, whether the ones this node appended as leader
// should be kept.
//
// Winning an election with no known leader is not a change: Status reports
// leader before this Ready is persisted, so a proposal may already be waiting
// here, accepted by this node as leader. Anything forwarded to the old leader
// failed when that leader went away, and a proposal made with no known leader
// was blocked in raft.Propose until now.
//
// SoftState only shows the latest leadership of a Ready, so when an election
// finishes between two Readies (slow fsyncs) the "no leader" step is never
// seen: the leader goes straight from the old one to this node. Proposals
// forwarded to the old leader may be lost and are failed, as on any change;
// proposals this node appended as the new leader are in its own log and are
// kept, or they would fail although they commit.
func (n *Node) leadershipChanged(ss *raft.SoftState) (fail, keepLocal bool) {
	if ss == nil {
		return false, false
	}
	wasLeader := n.isLeader
	gained := n.lead == raft.None && ss.Lead == n.cfg.ID
	tookOver := n.lead != raft.None && n.lead != n.cfg.ID && ss.Lead == n.cfg.ID && ss.RaftState == raft.StateLeader
	changed := (ss.Lead != n.lead && !gained) || (wasLeader && ss.RaftState != raft.StateLeader)
	n.lead, n.isLeader = ss.Lead, ss.RaftState == raft.StateLeader
	n.knownLead.Store(ss.Lead)
	return changed, changed && tookOver
}

// Propose appends data to the log and waits until this node has applied it,
// returning the result of StateMachine.Apply.
//
// If no leader is known, Propose returns raft.ErrProposalDropped at once
// (etcd raft would otherwise hold the proposal until a leader appears). If
// the leader changes before the entry is applied here, it returns
// ErrLeadershipLost right away rather than waiting for ctx: the entry may
// have been lost. Either way callers retry with the same request ID, and the
// state machine's dedup makes the retry safe.
func (n *Node) Propose(ctx context.Context, data []byte) (any, error) {
	return n.propose(ctx, data, true)
}

// propose is Propose; checkLeader=false skips the no-leader check, so tests
// can reach a proposal blocked inside raft.Propose.
func (n *Node) propose(ctx context.Context, data []byte, checkLeader bool) (any, error) {
	// failPending cancels pctx, which releases a raft.Propose that is
	// blocked because the leader went away after the check below (#27).
	pctx, cancel := context.WithCancel(ctx)
	defer cancel()
	// local: Raft already has this node as leader, so the entry goes into
	// this node's own log rather than being forwarded. The cached leader
	// answers on a steady leader; Raft is asked only when it disagrees.
	local := n.knownLead.Load() == n.cfg.ID || n.raft.Status().Lead == n.cfg.ID
	id, ch := n.register(cancel, local)
	defer n.forget(id)

	// Registered first, so a leader lost after this check is caught: its
	// SoftState reaches failPending only after this waiter exists. The
	// cached leader is enough while one is known; only when it shows none
	// does Propose ask Raft, whose view is ahead of the applied SoftState
	// (a node that just won an election accepts proposals before its first
	// leader SoftState is applied).
	if checkLeader && n.knownLead.Load() == raft.None && n.raft.Status().Lead == raft.None {
		return nil, raft.ErrProposalDropped
	}
	if err := n.raft.Propose(pctx, encode(id, data)); err != nil {
		select {
		case out := <-ch: // failed by failPending while blocked
			return out.val, out.err
		default:
		}
		if errors.Is(err, raft.ErrStopped) {
			return nil, ErrStopped
		}
		return nil, err
	}
	select {
	case out := <-ch:
		return out.val, out.err
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-n.stop:
		return nil, ErrStopped
	}
}

// Step feeds a message received from a peer into Raft.
func (n *Node) Step(ctx context.Context, m raftpb.Message) error {
	if m.From != raft.None && m.From == n.stepLead.Load() {
		now := time.Now()
		n.heard.Store(now.UnixNano())
		n.heardMono.Store(max(1, int64(now.Sub(n.started))))
	}
	return n.raft.Step(ctx, m)
}

// ReportUnreachable tells Raft that sending to a peer failed.
func (n *Node) ReportUnreachable(id uint64) { n.raft.ReportUnreachable(id) }

// ReportSnapshot tells Raft whether sending a snapshot to a peer succeeded.
func (n *Node) ReportSnapshot(id uint64, ok bool) {
	status := raft.SnapshotFinish
	if !ok {
		status = raft.SnapshotFailure
	}
	n.raft.ReportSnapshot(id, status)
}

// ElectionTimeout is the shortest time a follower waits without hearing
// from its leader before it starts an election: ElectionTicks ticks. (Raft
// randomizes each node's timeout between one and two times this.)
func (n *Node) ElectionTimeout() time.Duration {
	return time.Duration(n.cfg.ElectionTicks) * n.cfg.TickInterval
}

// Status returns the node's current view of the group.
func (n *Node) Status() Status {
	st := n.raft.Status()
	out := Status{
		ID:      n.cfg.ID,
		Leader:  st.Lead,
		Term:    st.Term,
		Role:    st.RaftState,
		Commit:  st.Commit,
		Applied: n.applied.Load(),
	}
	// Raft's own view can be a Ready ahead of the loop's: report the time
	// only for the leader it belongs to.
	if ns := n.leaderSince.Load(); out.Leader != raft.None && n.sinceLead.Load() == out.Leader {
		out.LeaderSince = time.Unix(0, ns)
		if d := n.heardMono.Load(); d != 0 && out.Leader != n.cfg.ID {
			// Add keeps started's monotonic reading.
			out.LeaderHeard = n.started.Add(time.Duration(d))
		}
	}
	if ns := n.prevHeard.Load(); ns != 0 {
		out.PrevLeaderHeard = time.Unix(0, ns)
	}
	if last, err := n.storage.LastIndex(); err == nil {
		out.LastIndex = last
	}
	if snap, err := n.storage.Snapshot(); err == nil {
		out.SnapshotIndex = snap.Metadata.Index
	}
	for id, pr := range st.Progress {
		if id != n.cfg.ID {
			out.Followers = append(out.Followers, FollowerProgress{ID: id, Match: pr.Match, RecentActive: pr.RecentActive})
		}
	}
	slices.SortFunc(out.Followers, func(a, b FollowerProgress) int { return cmp.Compare(a.ID, b.ID) })
	return out
}

// Stop stops the node and waits for its loop to exit. Safe to call twice.
func (n *Node) Stop() {
	n.stopOnce.Do(func() { close(n.stop) })
	<-n.done
}

// outcome is what a waiting Propose receives: the apply result, or an error.
type outcome struct {
	val any
	err error
}

// waiter is a Propose waiting for its entry to be applied.
type waiter struct {
	ch     chan outcome       // buffered (1)
	cancel context.CancelFunc // releases its raft.Propose call; may be nil
	local  bool               // proposed while Raft had this node as leader
}

// register picks a random proposal ID. IDs only need to be unique among the
// proposals currently waiting on this node; 64 random bits make a clash with
// an older entry still in the log vanishingly unlikely.
func (n *Node) register(cancel context.CancelFunc, local bool) (uint64, chan outcome) {
	ch := make(chan outcome, 1)
	n.mu.Lock()
	defer n.mu.Unlock()
	for {
		id := rand.Uint64()
		if _, taken := n.waiters[id]; id != 0 && !taken {
			n.waiters[id] = waiter{ch: ch, cancel: cancel, local: local}
			return id, ch
		}
	}
}

func (n *Node) forget(id uint64) {
	n.mu.Lock()
	delete(n.waiters, id)
	n.mu.Unlock()
}

func (n *Node) deliver(id uint64, res any) {
	n.mu.Lock()
	w, ok := n.waiters[id]
	delete(n.waiters, id)
	n.mu.Unlock()
	if ok {
		w.ch <- outcome{val: res} // buffered, never blocks
	}
}

// failPending fails every proposal still waiting on this node, including
// one still blocked in raft.Propose. With keepLocal it leaves the ones
// proposed while this node was leader (see leadershipChanged).
func (n *Node) failPending(err error, keepLocal bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	for id, w := range n.waiters {
		if keepLocal && w.local {
			continue
		}
		w.ch <- outcome{err: err} // buffered, never blocks
		if w.cancel != nil {
			w.cancel()
		}
		delete(n.waiters, id)
	}
}

// Entry framing: an 8-byte big-endian proposal ID, then the payload
// (a marshaled ShardCommand or CoordCommand).
const idLen = 8

func encode(id uint64, payload []byte) []byte {
	b := make([]byte, idLen+len(payload))
	binary.BigEndian.PutUint64(b, id)
	copy(b[idLen:], payload)
	return b
}

func decode(b []byte) (uint64, []byte, error) {
	if len(b) < idLen {
		return 0, nil, fmt.Errorf("entry too short (%d bytes)", len(b))
	}
	return binary.BigEndian.Uint64(b), b[idLen:], nil
}

// applyQueue is an unbounded FIFO from the Raft loop to the apply goroutine.
// Unbounded so the loop never blocks behind a slow apply; Raft already caps
// how many committed entries one Ready carries.
type applyQueue struct {
	mu     sync.Mutex
	items  []applyBatch
	closed bool
	ready  chan struct{} // capacity 1: "there may be something to pop"
}

func (q *applyQueue) push(b applyBatch) {
	q.mu.Lock()
	q.items = append(q.items, b)
	q.mu.Unlock()
	q.signal()
}

// close makes pop return false, dropping anything still queued.
func (q *applyQueue) close() {
	q.mu.Lock()
	q.closed, q.items = true, nil
	q.mu.Unlock()
	q.signal()
}

func (q *applyQueue) signal() {
	select {
	case q.ready <- struct{}{}:
	default:
	}
}

// pop waits for the next batch; false once the queue is closed.
func (q *applyQueue) pop() (applyBatch, bool) {
	for {
		q.mu.Lock()
		if q.closed {
			q.mu.Unlock()
			return applyBatch{}, false
		}
		if len(q.items) > 0 {
			b := q.items[0]
			q.items[0] = applyBatch{}
			q.items = q.items[1:]
			q.mu.Unlock()
			return b, true
		}
		q.mu.Unlock()
		<-q.ready
	}
}
