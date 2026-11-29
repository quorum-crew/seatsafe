package raftnode

import (
	"encoding/json"
	"io"
	"log"
	"slices"
	"testing"
	"time"

	"go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"

	"github.com/quorum-crew/seatsafe/internal/raftstore"
)

// A store whose saved commit index is below its snapshot's index still
// restarts (#51). Raft panics on such a HardState ("tocommit out of range"),
// so the node must raise the commit index to the snapshot index, which is
// committed by definition.
func TestRestartWithCommitBelowSnapshot(t *testing.T) {
	dir := t.TempDir()
	st, err := raftstore.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	data, err := json.Marshal([]string{"a", "b", "c"})
	if err != nil {
		t.Fatal(err)
	}
	snap := raftpb.Snapshot{
		Data: data,
		Metadata: raftpb.SnapshotMetadata{
			Index:     10,
			Term:      2,
			ConfState: raftpb.ConfState{Voters: []uint64{1}},
		},
	}
	// Commit 5 < snapshot index 10: what a lost commit-only HardState write
	// next to a durable snapshot would leave behind.
	if err := st.Save(raftpb.HardState{Term: 2, Vote: 1, Commit: 5}, nil, snap, true); err != nil {
		t.Fatal(err)
	}
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}

	st, err = raftstore.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	net := NewNetwork()
	defer net.Close()
	sm := &logSM{}
	n, err := Start(Config{
		ID: 1, Peers: []uint64{1}, SM: sm, Transport: net, Store: st,
		TickInterval: 10 * time.Millisecond,
		Logger:       &raft.DefaultLogger{Logger: log.New(io.Discard, "", 0)},
	})
	if err != nil {
		t.Fatal(err)
	}
	net.Add(1, n)
	defer n.Stop()

	if got := sm.snapshot(); !slices.Equal(got, []string{"a", "b", "c"}) {
		t.Fatalf("state machine after restart: %v", got)
	}
	if pos := propose(t, n, "d"); pos != 4 {
		t.Fatalf("new entry at position %d, want 4", pos)
	}
	if a := n.Status().Applied; a <= 10 {
		t.Fatalf("applied index %d, want past the snapshot (10)", a)
	}
}
