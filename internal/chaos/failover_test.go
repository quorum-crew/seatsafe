package chaos

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/quorum-crew/seatsafe/internal/loadgen"
)

const msNs = int64(time.Millisecond)

// A call every 10 ms to the group, answered 5 ms later, except that from
// 1002 ms nothing is answered until 1400 ms: the call of 1000 ms is the first
// one held up, so the client-side failover is 400 ms. Calls to another group
// go on, and a call of the group that failed fast during the stall counts as
// held up too.
func TestMeasureClientFailover(t *testing.T) {
	var attempts []loadgen.Attempt
	add := func(seat string, call, ret int64, code string) {
		attempts = append(attempts, loadgen.Attempt{RequestID: fmt.Sprint(len(attempts)), Seats: []string{seat}, CallNs: call, ReturnNs: ret, Code: code})
	}
	for t := int64(0); t < 2000*msNs; t += 10 * msNs {
		ret := t + 5*msNs
		if t >= 1000*msNs && t < 1400*msNs {
			ret = 1400*msNs + (t-1000*msNs)/100
		}
		add("e/mine/1", t, ret, "OK")
		add("e/other/1", t+msNs, t+6*msNs, "OK")
	}
	add("e/mine/2", 1050*msNs, 1100*msNs, "Unavailable")
	touches := func(a loadgen.Attempt) bool { return strings.Contains(a.Seats[0], "/mine/") }

	cf := MeasureClientFailover(attempts, touches, 900*msNs, 1600*msNs)
	if cf.D != 400*time.Millisecond || cf.Gap != 405*time.Millisecond || cf.Spacing != 10*time.Millisecond || cf.Calls != 201 {
		t.Fatalf("%+v, want D 400ms, Gap 405ms, Spacing 10ms, 201 calls", cf)
	}
	// The stall does not overlap the window: nothing is found there but the
	// ordinary spacing of answers.
	if cf := MeasureClientFailover(attempts, touches, 1500*msNs, 1900*msNs); cf.Gap != 10*time.Millisecond || cf.D != 5*time.Millisecond {
		t.Fatalf("outside the stall: %+v", cf)
	}
	if cf := MeasureClientFailover(nil, touches, 0, 1); cf.D != -1 || cf.Gap != -1 {
		t.Fatalf("no calls: %+v", cf)
	}
}

func TestGroupOf(t *testing.T) {
	path := filepath.Join(t.TempDir(), "shardmap.json")
	m := `{"version":1,"coordinator":{"nodes":["c:1"]},"shards":[{"shard_id":1,"nodes":["a:1"]},{"shard_id":2,"nodes":["b:1"]}],
		"sections":[{"event_id":"e","section_id":"s1","shard_id":1},{"event_id":"e","section_id":"s2","shard_id":2}]}`
	if err := os.WriteFile(path, []byte(m), 0o644); err != nil {
		t.Fatal(err)
	}
	touches, err := GroupOf(path)
	if err != nil {
		t.Fatal(err)
	}
	yes, no := true, false
	one := loadgen.Attempt{Seats: []string{"e/s1/a", "e/s1/b"}, Cross: &no}
	both := loadgen.Attempt{Seats: []string{"e/s1/a", "e/s2/b"}, Cross: &yes}
	old := loadgen.Attempt{Seats: []string{"e/s1/a", "e/s2/b"}} // no "cross" field
	for _, c := range []struct {
		a     loadgen.Attempt
		group int
		want  bool
	}{{one, 1, true}, {one, 2, false}, {one, CoordinatorGroup, false}, {both, 2, true}, {both, CoordinatorGroup, true}, {old, CoordinatorGroup, true}} {
		if got := touches(c.a, c.group); got != c.want {
			t.Errorf("%v in group %d: %v, want %v", c.a.Seats, c.group, got, c.want)
		}
	}
}

// The Raft-side failover comes from the fault's event and the nodes'
// leader_since, so it is exact even when every metrics read takes longer
// than the failover itself, which is what made the polled one read 1.0 to
// 1.3 s for every fault on Docker Desktop.
func TestFailoverIsTimedFromEvents(t *testing.T) {
	for _, step := range []Step{{KillLeader, TargetShard}, {PauseLeader, TargetCoordinator}, {Partition, TargetShard}, {AZOutage, ""}} {
		t.Run(string(step.Kind), func(t *testing.T) {
			r := &fakeRemote{election: 230 * time.Millisecond, metricsDelay: 400 * time.Millisecond}
			r.load = func(dir string, _ []string) (string, error) {
				start := time.Now()
				time.Sleep(1500 * time.Millisecond)
				outageRun(t, dir, start, nil)
				return consolePass, nil
			}
			cfg := Config{Runs: 1, Seed: 5, Plan: []Step{step},
				InjectAfter: [2]time.Duration{50 * time.Millisecond, 50 * time.Millisecond}, FaultFor: [2]time.Duration{time.Second, time.Second},
				HealTimeout: 5 * time.Second, Duration: time.Second, Resume: true, Out: t.TempDir(), Logf: func(string, ...any) {}}
			results, err := Campaign(context.Background(), &Cluster{Remote: r}, cfg)
			if err != nil || len(results) != 1 {
				t.Fatalf("%v %v", results, err)
			}
			res := results[0]
			want := 230 * time.Millisecond
			if step.Kind == AZOutage && res.Zone != "us-west-2b" {
				want = 0 // node 2, every group's leader, is in zone b
			}
			if d := res.Failover - want; d < -time.Microsecond || d > time.Microsecond {
				t.Fatalf("failover %v (%s), want %v", res.Failover, res.FailoverErr, want)
			}
			if step.Kind == AZOutage {
				if len(res.GroupFailover) != len(GroupIDs()) {
					t.Fatalf("per group: %v", res.GroupFailover)
				}
				for g, d := range res.GroupFailover {
					if e := d - want; e < -time.Microsecond || e > time.Microsecond {
						t.Fatalf("group %d: %v, want %v", g, d, want)
					}
				}
			}
		})
	}
}

// The Compose cluster's fault time: the kill or pause event of the
// container, or the disconnect event of the cluster network that names it.
func TestComposeFaultAt(t *testing.T) {
	d := &eventDocker{fakeDocker: fakeDocker{leader: 2}, id: "abc123"}
	c := &Cluster{Docker: d, Project: "seatsafe"}
	since, until := time.Unix(100, 0), time.Unix(200, 0)
	d.events = "150000000001 kill\n150000000002 die\n"
	at, err := c.FaultAt(context.Background(), &Fault{Kind: KillLeader, Targets: []string{"shard1-node2"}}, since, until)
	if err != nil || at.UnixNano() != 150000000001 {
		t.Fatalf("kill at %v, %v", at.UnixNano(), err)
	}
	d.events, d.network = "", "160000000005 disconnect other\n160000000009 disconnect abc123\n"
	at, err = c.FaultAt(context.Background(), &Fault{Kind: Partition, Targets: []string{"shard1-node2"}}, since, until)
	if err != nil || at.UnixNano() != 160000000009 {
		t.Fatalf("disconnect at %v, %v", at.UnixNano(), err)
	}
	if _, err := c.FaultAt(context.Background(), &Fault{Kind: PauseLeader, Targets: []string{"shard1-node2"}}, since, until); err == nil {
		t.Fatal("no pause event, but a time")
	}
	want := "events --since 100.000000000 --until 200.000000000 --filter container=seatsafe-shard1-node2-1 --filter event=kill --filter event=pause"
	if !strings.Contains(strings.Join(d.commands(), "\n"), want) {
		t.Fatalf("commands %q, want one with %q", d.commands(), want)
	}
}

type eventDocker struct {
	fakeDocker
	id, events, network string
}

func (d *eventDocker) Run(ctx context.Context, args ...string) (string, error) {
	out, err := d.fakeDocker.Run(ctx, args...)
	switch {
	case args[0] == "inspect":
		return d.id + "\n", nil
	case args[0] == "events" && strings.Contains(strings.Join(args, " "), "type=network"):
		return d.network, nil
	case args[0] == "events":
		return d.events, nil
	}
	return out, err
}

func TestEventsCmd(t *testing.T) {
	cmd := EventsCmd("ss-shard1-node2", "seatsafe-local", time.Unix(5, 250), time.Unix(9, 0))
	for _, want := range []string{
		"docker events --since 5.000000250 --until 9.000000000 --filter container='ss-shard1-node2' --filter event=kill --filter event=pause --format '{{.TimeNano}} {{.Action}}'",
		"id=$(docker inspect -f '{{.Id}}' 'ss-shard1-node2')",
		"--filter type=network --filter event=disconnect --filter network='seatsafe-local'",
		`grep "$id"`,
	} {
		if !strings.Contains(cmd, want) {
			t.Fatalf("missing %q in\n%s", want, cmd)
		}
	}
	evs := ParseEvents("12 kill\nnot a line\n13 disconnect d00d\n\n")
	if len(evs) != 2 || evs[0].Action != "kill" || evs[1].At.UnixNano() != 13 {
		t.Fatalf("%+v", evs)
	}
}
