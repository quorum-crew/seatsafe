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

// synthetic is a history with an order every 10 ms to the group "mine",
// through two routers in turn, answered 5 ms later. The fault command is
// started at 1000 ms and the group's leader is gone 2 ms later. Router a
// finds the new one at 1300 ms, router b only at 1700 ms: the orders through
// b wait longest, and the first of them after the fault time, sent at
// 1010 ms, waits 690 ms. One order through a got UNAVAILABLE at once and was
// answered on its retry, with the same request_id, at 1300 ms; one got no
// answer. An order sent 5 ms before the fault time was caught too and waited
// 905 ms. Orders to the group "other" go on.
func synthetic() []loadgen.Attempt {
	var attempts []loadgen.Attempt
	add := func(id, seat string, call, ret int64, code string) {
		attempts = append(attempts, loadgen.Attempt{RequestID: id, Seats: []string{seat}, CallNs: call, ReturnNs: ret, Code: code})
	}
	n := 0
	for t := int64(0); t < 4000*msNs; t += 10 * msNs {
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
	add("early", "e/mine/4", 995*msNs, 1900*msNs, "OK")
	add("retried", "e/mine/2", 1050*msNs, 1051*msNs, "Unavailable")
	add("retried", "e/mine/2", 1061*msNs, 1300*msNs, "OK")
	add("lost", "e/mine/3", 1100*msNs, 1600*msNs, "DeadlineExceeded")
	// Long after the fault: a stall that is not this failover.
	add("late", "e/mine/5", 3200*msNs, 3900*msNs, "OK")
	return attempts
}

// The client-side failover of a synthetic history is the wait of the order
// that waited longest among those first sent within ClientWindow after the
// fault time: not of one sent before it, and not of one sent later.
func TestMeasureClientFailover(t *testing.T) {
	attempts := synthetic()
	touches := func(a loadgen.Attempt) bool { return strings.Contains(a.Seats[0], "/mine/") }
	fault := 1000 * msNs
	window := int64(ClientWindow)
	if ClientWindow != 2*time.Second {
		t.Fatalf("ClientWindow is %v, want 2s", ClientWindow)
	}

	cf := MeasureClientFailover(attempts, touches, fault, fault+window)
	// 200 orders of the loop in [1000, 3000) ms, plus "retried" and "lost".
	if cf.D != 690*time.Millisecond || cf.Start != 1010*msNs || cf.Spacing != 10*time.Millisecond || cf.Orders != 202 || cf.Unanswered != 1 {
		t.Fatalf("%+v, want 690ms from 1010ms, spacing 10ms, 202 orders, 1 unanswered", cf)
	}
	// With the fault time 10 ms earlier, "early" (sent at 995 ms, 905 ms)
	// is in the window and is the longest.
	if cf := MeasureClientFailover(attempts, touches, 990*msNs, 990*msNs+window); cf.D != 905*time.Millisecond || cf.Start != 995*msNs {
		t.Fatalf("fault 10 ms earlier: %+v, want 905ms from 995ms", cf)
	}
	// The order sent at 3200 ms waited 700 ms, more than any in the window
	// of the fault at 1000 ms; it counts only for a fault it follows.
	if cf := MeasureClientFailover(attempts, touches, 1750*msNs, 1750*msNs+window); cf.D != 700*time.Millisecond || cf.Start != 3200*msNs {
		t.Fatalf("a later fault: %+v, want 700ms from 3200ms", cf)
	}
	// Away from any stall an order waits its 5 ms.
	if cf := MeasureClientFailover(attempts, touches, 0, 900*msNs); cf.D != 5*time.Millisecond {
		t.Fatalf("outside the fault: %+v", cf)
	}
	// The other group never waited.
	other := func(a loadgen.Attempt) bool { return strings.Contains(a.Seats[0], "/other/") }
	if cf := MeasureClientFailover(attempts, other, fault, fault+window); cf.D != 5*time.Millisecond {
		t.Fatalf("other group: %+v", cf)
	}
	// The retried order alone: from its first attempt to the answer of its
	// retry.
	only := func(a loadgen.Attempt) bool { return a.RequestID == "retried" }
	if cf := MeasureClientFailover(attempts, only, fault, fault+window); cf.D != 250*time.Millisecond {
		t.Fatalf("retried order: %+v", cf)
	}
	if cf := MeasureClientFailover(nil, touches, 0, 1); cf.D != -1 || cf.Orders != 0 {
		t.Fatalf("no calls: %+v", cf)
	}
}

// The same history read back from a run directory, as a campaign does: the
// fault time is a wall-clock time, the history counts from the load's start.
func TestClientFailoversFromRunDirectory(t *testing.T) {
	dir := t.TempDir()
	shardMap := filepath.Join(dir, "shardmap.json")
	m := `{"version":1,"coordinator":{"nodes":["c:1"]},"shards":[{"shard_id":1,"nodes":["a:1"]},{"shard_id":2,"nodes":["b:1"]}],
		"sections":[{"event_id":"e","section_id":"mine","shard_id":1},{"event_id":"e","section_id":"other","shard_id":2}]}`
	if err := os.WriteFile(shardMap, []byte(m), 0o644); err != nil {
		t.Fatal(err)
	}
	var b strings.Builder
	for _, a := range synthetic() {
		fmt.Fprintf(&b, `{"client_id":1,"request_id":"%s","seats":["%s"],"call_ns":%d,"return_ns":%d,"outcome":"","replayed":false,"code":"%s","cross":false}`+"\n",
			a.RequestID, a.Seats[0], a.CallNs, a.ReturnNs, a.Code)
	}
	if err := os.WriteFile(filepath.Join(dir, "history.jsonl"), []byte(b.String()), 0o644); err != nil {
		t.Fatal(err)
	}
	started := time.Date(2026, 11, 29, 8, 0, 0, 0, time.UTC)
	if err := os.WriteFile(filepath.Join(dir, "summary.json"), []byte(fmt.Sprintf(`{"started_unix_ns": %d}`, started.UnixNano())), 0o644); err != nil {
		t.Fatal(err)
	}
	cfs, err := clientFailovers(dir, shardMap, []int{1, 2}, started.Add(time.Second))
	if err != nil {
		t.Fatal(err)
	}
	if cf := cfs[1]; cf.D != 690*time.Millisecond || cf.StartUnixNs != started.Add(1010*time.Millisecond).UnixNano() || cf.Spacing != 10*time.Millisecond {
		t.Fatalf("faulted group: %+v, want 690ms from 1010ms after the start, spacing 10ms", cf)
	}
	if cf := cfs[2]; cf.D != 5*time.Millisecond {
		t.Fatalf("other group: %+v, want 5ms", cf)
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

// The Raft-side failover comes from the nodes' own previous_leader_heard
// and leader_since, so it is exact even when every metrics read takes longer
// than the failover itself, which is what made the polled one read 1.0 to
// 1.3 s for every fault on Docker Desktop.
func TestFailoverIsTimedByTheNodes(t *testing.T) {
	for _, step := range []Step{{KillLeader, TargetShard}, {PauseLeader, TargetCoordinator}, {Partition, TargetShard}, {AZOutage, ""}} {
		t.Run(string(step.Kind), func(t *testing.T) {
			r := &fakeRemote{election: 230 * time.Millisecond, metricsDelay: 400 * time.Millisecond}
			r.load = func(dir string, _ []string) (string, error) {
				start := time.Now()
				time.Sleep(1500 * time.Millisecond)
				outageRun(t, dir, start, nil)
				return consolePass, nil
			}
			cfg := Config{ShardMap: testShardMap(t), Runs: 1, Seed: 5, Plan: []Step{step},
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
			if want > 0 && (res.HeardAtUnixNs == 0 || res.LeaderAtUnixNs-res.HeardAtUnixNs < int64(229*time.Millisecond)) {
				t.Fatalf("old leader heard at %d, new one at %d", res.HeardAtUnixNs, res.LeaderAtUnixNs)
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
	cfg := Config{ShardMap: testShardMap(t), Runs: 1, Seed: 5, Plan: []Step{{KillLeader, TargetShard}},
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
	res := results[0]
	if res.InjectAt < 200*time.Millisecond || res.InjectAt > 400*time.Millisecond || (res.HeardAtUnixNs-killed.UnixNano()) > 2000 || (killed.UnixNano()-res.HeardAtUnixNs) > 2000 || res.LeaderAtUnixNs == 0 {
		t.Fatalf("inject at %v, old leader heard at %d, leader at %d", res.InjectAt, res.HeardAtUnixNs, res.LeaderAtUnixNs)
	}
	// The fault time is this tool's clock when it started the kill: just
	// before the kill took effect, not a time read back from the cluster.
	if d := killed.UnixNano() - res.FaultAtUnixNs; res.FaultAtUnixNs == 0 || d < 0 || d > int64(50*time.Millisecond) {
		t.Fatalf("fault time %d is %d ns before the kill took effect, want 0 to 50 ms", res.FaultAtUnixNs, d)
	}
}

// testShardMap writes a shard map for these tests. It has the sections of
// the synthetic history ("mine" and "other"), and not section "s" of the
// canned histories, whose times are made up: with no order on any group,
// those runs have no client-side failover to measure, which is not an error.
func testShardMap(t *testing.T) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "shardmap.json")
	m := `{"version":1,"coordinator":{"nodes":["c:1"]},"shards":[{"shard_id":1,"nodes":["a:1"]},{"shard_id":2,"nodes":["b:1"]},{"shard_id":3,"nodes":["d:1"]}],
		"sections":[{"event_id":"e","section_id":"mine","shard_id":1},{"event_id":"e","section_id":"other","shard_id":2}]}`
	if err := os.WriteFile(path, []byte(m), 0o644); err != nil {
		t.Fatal(err)
	}
	return path
}

// A fault run whose client-side failover could not be measured is an ERROR,
// never a pass: a campaign started without its shard map (a detached one
// used to be) ran every run to the end and recorded -1 for each.
func TestUnmeasuredClientFailoverIsAnError(t *testing.T) {
	campaign := func(shardMap string) Result {
		t.Helper()
		r := &fakeRemote{}
		r.load = func(dir string, _ []string) (string, error) {
			start := time.Now()
			time.Sleep(700 * time.Millisecond)
			outageRun(t, dir, start, nil)
			return consolePass, nil
		}
		results, err := Campaign(context.Background(), &Cluster{Remote: r}, Config{Runs: 1, Seed: 5, Plan: []Step{{KillLeader, TargetShard}},
			ShardMap:    shardMap,
			InjectAfter: [2]time.Duration{100 * time.Millisecond, 100 * time.Millisecond}, FaultFor: [2]time.Duration{200 * time.Millisecond, 200 * time.Millisecond},
			HealTimeout: 5 * time.Second, Duration: time.Second, Resume: true, Out: t.TempDir(), Logf: func(string, ...any) {}})
		if err != nil || len(results) != 1 {
			t.Fatalf("%v %v", results, err)
		}
		return results[0]
	}
	missing := campaign(filepath.Join(t.TempDir(), "no-such-shardmap.json"))
	if missing.Verdict != VerdictError || missing.ClientFailover != -1 || !strings.Contains(missing.Reason, "client-side failover not measured") || !strings.Contains(missing.Reason, "no-such-shardmap.json") {
		t.Fatalf("without a shard map: verdict %s, client failover %v, reason %q; want ERROR, -1 and the missing file named", missing.Verdict, missing.ClientFailover, missing.Reason)
	}
	s := Summarize([]Result{missing})
	if !strings.Contains(s, "0 PASS") || !strings.Contains(s, "1 ERROR") || !strings.Contains(s, "client-side failover not measured") {
		t.Fatalf("the summary does not count the run as an error:\n%s", s)
	}
	// With the shard map the same run passes.
	if ok := campaign(testShardMap(t)); ok.Verdict != VerdictPass || ok.ClientFailoverErr != "" {
		t.Fatalf("with a shard map: verdict %s, %q", ok.Verdict, ok.ClientFailoverErr)
	}
}

// What decides: an unmeasured failover turns a pass into an ERROR, and
// leaves a real failure a failure.
func TestDecideClientFailoverError(t *testing.T) {
	r := Result{Audit: "audit PASS: 3 orders", Fault: "kill-leader shard 1 shard1-node2", ClientFailoverErr: "no order to shard 1 was first sent within 2s after the fault, of 40 orders to it in the run"}
	r.decide(nil, nil, nil, nil)
	if r.Verdict != VerdictError || !strings.Contains(r.Reason, "no order to shard 1") {
		t.Fatalf("%s %q", r.Verdict, r.Reason)
	}
	f := Result{Audit: "audit FAIL: double-booked 1", Fault: "kill-leader shard 1 shard1-node2", ClientFailoverErr: "x"}
	f.decide(nil, nil, nil, nil)
	if f.Verdict != VerdictFail {
		t.Fatalf("a failed audit with an unmeasured failover: %s", f.Verdict)
	}
	ok := Result{Audit: "audit PASS: 3 orders", Fault: "kill-leader shard 1 shard1-node2"}
	ok.decide(nil, nil, nil, nil)
	if ok.Verdict != VerdictPass {
		t.Fatalf("%s %q", ok.Verdict, ok.Reason)
	}
}

// Touched tells "the load never used this group" (nothing to measure) from
// "it did, but not in the window" (a measurement is missing).
func TestMeasureClientFailoverTouched(t *testing.T) {
	attempts := synthetic()
	mine := func(a loadgen.Attempt) bool { return strings.Contains(a.Seats[0], "/mine/") }
	nobody := func(a loadgen.Attempt) bool { return false }
	if cf := MeasureClientFailover(attempts, nobody, 1000*msNs, 3000*msNs); cf.D != -1 || cf.Touched != 0 {
		t.Fatalf("a group with no orders: %+v", cf)
	}
	if cf := MeasureClientFailover(attempts, mine, 9000*msNs, 11000*msNs); cf.D != -1 || cf.Touched != 404 {
		t.Fatalf("a window after the load: %+v, want -1 with 404 orders touched", cf)
	}
}
