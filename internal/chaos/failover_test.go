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

// An order every 10 ms to the group, through two routers in turn, answered
// 5 ms later. At 1002 ms the group's leader goes away. Router a finds the new
// one at 1300 ms, router b only at 1700 ms: the orders through b wait
// longest, and the one sent at 1010 ms waits 690 ms. One order through a got
// UNAVAILABLE at once and was answered on its retry, with the same
// request_id, at 1300 ms. Orders to another group go on.
func TestMeasureClientFailover(t *testing.T) {
	var attempts []loadgen.Attempt
	add := func(id, seat string, call, ret int64, code string) {
		attempts = append(attempts, loadgen.Attempt{RequestID: id, Seats: []string{seat}, CallNs: call, ReturnNs: ret, Code: code})
	}
	n := 0
	for t := int64(0); t < 2000*msNs; t += 10 * msNs {
		n++
		ret := t + 5*msNs
		viaB := n%2 == 0
		switch {
		case t >= 1000*msNs && t < 1300*msNs && !viaB:
			ret = 1300 * msNs
		case t >= 1000*msNs && t < 1700*msNs && viaB:
			ret = 1700 * msNs
		}
		add(fmt.Sprint("m", n), "e/mine/1", t, ret, "OK")
		add(fmt.Sprint("o", n), "e/other/1", t+msNs, t+6*msNs, "OK")
	}
	add("retried", "e/mine/2", 1050*msNs, 1051*msNs, "Unavailable")
	add("retried", "e/mine/2", 1061*msNs, 1300*msNs, "OK")
	add("lost", "e/mine/3", 1100*msNs, 1600*msNs, "DeadlineExceeded")
	touches := func(a loadgen.Attempt) bool { return strings.Contains(a.Seats[0], "/mine/") }

	cf := MeasureClientFailover(attempts, touches, 900*msNs, 1600*msNs)
	if cf.D != 690*time.Millisecond || cf.Start != 1010*msNs || cf.Spacing != 10*time.Millisecond || cf.Orders != 72 || cf.Unanswered != 1 {
		t.Fatalf("%+v, want 690ms from 1010ms, spacing 10ms, 72 orders, 1 unanswered", cf)
	}
	// Away from the fault an order waits its 5 ms.
	if cf := MeasureClientFailover(attempts, touches, 1750*msNs, 1900*msNs); cf.D != 5*time.Millisecond {
		t.Fatalf("outside the fault: %+v", cf)
	}
	// The retried order alone: from its first attempt to the answer of its
	// retry.
	only := func(a loadgen.Attempt) bool { return a.RequestID == "retried" }
	if cf := MeasureClientFailover(attempts, only, 0, 2000*msNs); cf.D != 250*time.Millisecond {
		t.Fatalf("retried order: %+v", cf)
	}
	if cf := MeasureClientFailover(nil, touches, 0, 1); cf.D != -1 || cf.Orders != 0 {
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

// On a remote cluster the load generators start together some time after
// the load is asked for (a baseline read, then a common start time). The
// fault is timed from that start, so it never comes before the load.
func TestFaultWaitsForTheLoad(t *testing.T) {
	r := &fakeRemote{startIn: 600 * time.Millisecond}
	var asked time.Time
	r.load = func(dir string, _ []string) (string, error) {
		asked = time.Now()
		time.Sleep(1500 * time.Millisecond)
		outageRun(t, dir, asked, nil)
		return consolePass, nil
	}
	cfg := Config{Runs: 1, Seed: 5, Plan: []Step{{KillLeader, TargetShard}},
		InjectAfter: [2]time.Duration{200 * time.Millisecond, 200 * time.Millisecond}, FaultFor: [2]time.Duration{300 * time.Millisecond, 300 * time.Millisecond},
		HealTimeout: 5 * time.Second, Duration: time.Second, Resume: true, Out: t.TempDir(), Logf: func(string, ...any) {}}
	results, err := Campaign(context.Background(), &Cluster{Remote: r}, cfg)
	if err != nil || len(results) != 1 || results[0].Verdict != VerdictPass {
		t.Fatalf("%+v %v", results, err)
	}
	var killed time.Time
	for _, at := range r.faultAt {
		killed = at
	}
	if d := killed.Sub(asked); d < 800*time.Millisecond {
		t.Fatalf("killed %v after the load was asked for; the load starts after 600ms and the fault 200ms into it", d)
	}
	if res := results[0]; res.InjectAt < 200*time.Millisecond || res.InjectAt > 400*time.Millisecond || res.FaultAtUnixNs != killed.UnixNano() || res.LeaderAtUnixNs == 0 {
		t.Fatalf("inject at %v, fault at %d, leader at %d", res.InjectAt, res.FaultAtUnixNs, res.LeaderAtUnixNs)
	}
}
