package clusterctl

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/quorum-crew/seatsafe/internal/inventory"
)

// genDir makes a gen directory with the files a campaign reads.
func genDir(t *testing.T, names ...string) string {
	t.Helper()
	dir := t.TempDir()
	for _, name := range names {
		if err := os.WriteFile(filepath.Join(dir, name), []byte("{}\n"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	return dir
}

// Everything a detached campaign reads on its host is copied there: the
// inventory, the layout and the shard map (and the key, if asked). Without
// the shard map the campaign ran and recorded no client failover at all.
func TestDetachCopiesEveryFileTheCampaignReads(t *testing.T) {
	f := &Fake{}
	c := newCtl(t, f)
	c.Dir = genDir(t, "layout.json", "shardmap.json")
	inv := filepath.Join(t.TempDir(), "inventory.yaml")
	src, _ := os.ReadFile(filepath.Join("..", "..", "deploy", "aws", "inventory.example.yaml"))
	if err := os.WriteFile(inv, src, 0o644); err != nil {
		t.Fatal(err)
	}

	files := c.detachFiles("/opt/seatsafe", inv, "")
	var remote []string
	for _, df := range files {
		remote = append(remote, df.Remote)
	}
	want := []string{"/opt/seatsafe/inventory.yaml", "/opt/seatsafe/gen/layout.json", "/opt/seatsafe/gen/shardmap.json"}
	if !slices.Equal(remote, want) {
		t.Fatalf("files for the campaign host: %v, want %v", remote, want)
	}
	if got := c.detachFiles("/opt/seatsafe", inv, "~/.ssh/key"); len(got) != 4 || got[3].Remote != "/opt/seatsafe/ssh_key" {
		t.Fatalf("with a key: %+v", got)
	}

	if _, err := c.Detach(context.Background(), inv, "", "night", []string{"-runs", "3"}); err != nil {
		t.Fatal(err)
	}
	cmds := f.On("loadgen-1")
	for _, name := range []string{"layout.json", "shardmap.json"} {
		copy := "copy " + filepath.ToSlash(filepath.Join(c.Dir, name)) + " -> /opt/seatsafe/gen/" + name
		if !slices.Contains(cmds, copy) {
			t.Fatalf("%s was not copied to the campaign host; commands:\n%s", name, strings.Join(cmds, "\n"))
		}
		if !slices.Contains(cmds, "test -s /opt/seatsafe/gen/"+name) {
			t.Fatalf("%s is not checked on the host before the campaign starts:\n%s", name, strings.Join(cmds, "\n"))
		}
	}
	// The campaign reads its gen directory: what was copied is under it.
	start := cmds[len(cmds)-1]
	if !strings.Contains(start, "-dir /opt/seatsafe/gen ") || !strings.Contains(start, "nohup ") {
		t.Fatalf("start command: %s", start)
	}
}

// A campaign, detached or not, does not start without its shard map: it
// would run to the end and measure nothing.
func TestCampaignRefusesWithoutItsFiles(t *testing.T) {
	inv := filepath.Join(t.TempDir(), "inventory.yaml")
	src, _ := os.ReadFile(filepath.Join("..", "..", "deploy", "aws", "inventory.example.yaml"))
	if err := os.WriteFile(inv, src, 0o644); err != nil {
		t.Fatal(err)
	}
	for _, missing := range CampaignFiles {
		var have []string
		for _, name := range CampaignFiles {
			if name != missing {
				have = append(have, name)
			}
		}
		f := &Fake{}
		c := newCtl(t, f)
		c.Dir = genDir(t, have...)
		if _, err := c.Detach(context.Background(), inv, "", "night", []string{"-runs", "3"}); err == nil || !strings.Contains(err.Error(), missing) {
			t.Fatalf("detach without %s: %v", missing, err)
		}
		if _, err := c.Campaign(context.Background(), CampaignOptions{Runs: 1, Out: t.TempDir()}); err == nil || !strings.Contains(err.Error(), missing) {
			t.Fatalf("campaign without %s: %v", missing, err)
		}
		if n := len(f.Calls()); n != 0 {
			t.Fatalf("without %s, %d commands were still run: %v", missing, n, f.Calls())
		}
	}

	// The load generators' own copies (push puts them there) are checked too.
	f := &Fake{Reply: func(h inventory.Host, cmd string) (string, error) {
		if h.Name == "loadgen-2" && strings.HasPrefix(cmd, "test -s") {
			return "", errors.New("exit status 1")
		}
		return "", nil
	}}
	c := newCtl(t, f)
	c.Dir = genDir(t, CampaignFiles...)
	_, err := c.Campaign(context.Background(), CampaignOptions{Runs: 1, Out: t.TempDir()})
	if err == nil || !strings.Contains(err.Error(), "loadgen-2") || !strings.Contains(err.Error(), "clusterctl push") {
		t.Fatalf("campaign with a load generator that was not pushed to: %v", err)
	}
	if cmd := f.On("loadgen-2")[0]; !strings.Contains(cmd, "test -s /opt/seatsafe/shardmap.json") || !strings.Contains(cmd, "test -s /opt/seatsafe/seed/shard3.json") {
		t.Fatalf("check on a load generator: %s", cmd)
	}

	// And a host where the copy did not arrive stops the detach before nohup.
	f = &Fake{Reply: func(_ inventory.Host, cmd string) (string, error) {
		if cmd == "test -s /opt/seatsafe/gen/shardmap.json" {
			return "", errors.New("exit status 1")
		}
		return "", nil
	}}
	c = newCtl(t, f)
	c.Dir = genDir(t, CampaignFiles...)
	if _, err := c.Detach(context.Background(), inv, "", "night", nil); err == nil || !strings.Contains(err.Error(), "/opt/seatsafe/gen/shardmap.json") {
		t.Fatalf("detach when the shard map did not arrive: %v", err)
	}
	for _, cmd := range f.On("loadgen-1") {
		if strings.Contains(cmd, "nohup") {
			t.Fatalf("the campaign was started anyway: %s", cmd)
		}
	}
}

// fakeSCP stands in for ssh and scp on one machine. Its scp does what the
// real one does with -r and a target directory that exists: it puts the
// source inside it.
func fakeSCP(t *testing.T) func(ctx context.Context, name string, args ...string) (string, error) {
	strip := func(s string) string {
		if _, path, ok := strings.Cut(s, ":"); ok && strings.Contains(s, "@") {
			return path
		}
		return s
	}
	return func(_ context.Context, name string, args ...string) (string, error) {
		switch name {
		case "ssh":
			out, err := exec.Command("sh", "-c", args[len(args)-1]).CombinedOutput()
			return string(out), err
		case "scp":
			src, dst := strip(args[len(args)-2]), strip(args[len(args)-1])
			st, err := os.Stat(src)
			if err != nil {
				return "", err
			}
			if d, err := os.Stat(dst); err == nil && d.IsDir() {
				dst = filepath.Join(dst, filepath.Base(src)) // into the existing directory
			}
			if st.IsDir() && !slices.Contains(args, "-r") {
				return "", fmt.Errorf("scp: %s: not a regular file", src)
			}
			return "", copyTree(src, dst)
		}
		t.Fatalf("unexpected program %s", name)
		return "", nil
	}
}

func tree(t *testing.T, root string) []string {
	t.Helper()
	var out []string
	_ = filepath.WalkDir(root, func(p string, d os.DirEntry, err error) error {
		if err == nil && !d.IsDir() {
			rel, _ := filepath.Rel(root, p)
			b, _ := os.ReadFile(p)
			out = append(out, filepath.ToSlash(rel)+"="+strings.TrimSpace(string(b)))
		}
		return nil
	})
	slices.Sort(out)
	return out
}

func write(t *testing.T, path, body string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(body+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
}

// Fetching a directory never nests it, whether the target exists or not:
// the worker directories of a run that is started again, the single load
// generator's w0 fetched into the run's directory, and a campaign's results
// fetched a second time.
func TestSSHFetchNeverNests(t *testing.T) {
	s := SSH{User: "ec2-user", Key: "k", program: fakeSCP(t)}
	h := inventory.Host{Name: "loadgen-1", PublicIP: "203.0.113.1"}
	remote, local := t.TempDir(), t.TempDir()
	ctx := context.Background()

	// Several load generators: <run>/workers/w0, twice (a resumed run).
	write(t, filepath.Join(remote, "run1", "w0", "summary.json"), "first")
	write(t, filepath.Join(remote, "run1", "w0", "history.jsonl"), "h1")
	w0 := filepath.Join(local, "run-0001", "workers", "w0")
	for try := 1; try <= 2; try++ {
		if err := s.Fetch(ctx, h, filepath.Join(remote, "run1", "w0"), w0); err != nil {
			t.Fatal(err)
		}
		if got := tree(t, filepath.Join(local, "run-0001")); !slices.Equal(got, []string{"workers/w0/history.jsonl=h1", "workers/w0/summary.json=first"}) {
			t.Fatalf("fetch %d of a worker's directory: %v", try, got)
		}
	}
	// The second try of the run has new files: they replace the old ones.
	write(t, filepath.Join(remote, "run2", "w0", "summary.json"), "second")
	if err := s.Fetch(ctx, h, filepath.Join(remote, "run2", "w0"), w0); err != nil {
		t.Fatal(err)
	}
	if got := tree(t, w0); !slices.Contains(got, "summary.json=second") || len(got) != 2 {
		t.Fatalf("after the run's second try: %v", got)
	}

	// One load generator: w0's contents go into the run's directory, which
	// exists and has the worker's console output in it.
	single := filepath.Join(local, "run-0002")
	write(t, filepath.Join(single, "worker-0.txt"), "console")
	if err := s.Fetch(ctx, h, filepath.Join(remote, "run1", "w0"), single); err != nil {
		t.Fatal(err)
	}
	if got := tree(t, single); !slices.Equal(got, []string{"history.jsonl=h1", "summary.json=first", "worker-0.txt=console"}) {
		t.Fatalf("single load generator: %v", got)
	}

	// A campaign's results, fetched while it runs and again when it is done.
	write(t, filepath.Join(remote, "results", "night", "runs.jsonl"), "1 run")
	write(t, filepath.Join(remote, "results", "night", "run-0001", "fault.txt"), "f")
	to := filepath.Join(local, "campaign", "1")
	if err := os.MkdirAll(to, 0o755); err != nil { // aws-day.sh makes it first
		t.Fatal(err)
	}
	for _, body := range []string{"1 run", "3 runs"} {
		write(t, filepath.Join(remote, "results", "night", "runs.jsonl"), body)
		if err := s.Fetch(ctx, h, filepath.Join(remote, "results", "night"), to); err != nil {
			t.Fatal(err)
		}
		if got := tree(t, to); !slices.Equal(got, []string{"run-0001/fault.txt=f", "runs.jsonl=" + body}) {
			t.Fatalf("campaign results: %v", got)
		}
	}

	// A single file still lands on the path it was given.
	write(t, filepath.Join(remote, "baseline.jsonl"), "b")
	if err := s.Fetch(ctx, h, filepath.Join(remote, "baseline.jsonl"), filepath.Join(single, "baseline.jsonl")); err != nil {
		t.Fatal(err)
	}
	if b, _ := os.ReadFile(filepath.Join(single, "baseline.jsonl")); strings.TrimSpace(string(b)) != "b" {
		t.Fatalf("a fetched file: %q", b)
	}
	// Nothing is left behind next to the targets.
	for _, dir := range []string{local, filepath.Join(local, "run-0001", "workers"), filepath.Join(local, "campaign")} {
		entries, _ := os.ReadDir(dir)
		for _, e := range entries {
			if strings.Contains(e.Name(), ".part-") {
				t.Fatalf("left behind: %s", filepath.Join(dir, e.Name()))
			}
		}
	}
}

// Copying a directory to a host never nests it either, on the first push
// and on every later one.
func TestSSHCopyNeverNests(t *testing.T) {
	s := SSH{User: "ec2-user", Key: "k", program: fakeSCP(t)}
	h := inventory.Host{Name: "monitor", PublicIP: "203.0.113.2"}
	local, remote := t.TempDir(), t.TempDir()
	ctx := context.Background()
	write(t, filepath.Join(local, "grafana", "provisioning", "dashboards", "d.json"), "v1")
	target := filepath.Join(remote, "opt", "grafana")
	if err := os.MkdirAll(filepath.Dir(target), 0o755); err != nil {
		t.Fatal(err)
	}
	for _, body := range []string{"v1", "v2"} {
		write(t, filepath.Join(local, "grafana", "provisioning", "dashboards", "d.json"), body)
		if err := s.Copy(ctx, h, filepath.Join(local, "grafana"), target); err != nil {
			t.Fatal(err)
		}
		if got := tree(t, filepath.Join(remote, "opt")); !slices.Equal(got, []string{"grafana/provisioning/dashboards/d.json=" + body}) {
			t.Fatalf("pushed directory: %v", got)
		}
	}
	write(t, filepath.Join(local, "env"), "A=1")
	if err := s.Copy(ctx, h, filepath.Join(local, "env"), filepath.Join(remote, "opt", "env")); err != nil {
		t.Fatal(err)
	}
	if got := tree(t, filepath.Join(remote, "opt")); !slices.Contains(got, "env=A=1") || len(got) != 2 {
		t.Fatalf("pushed file: %v", got)
	}
}

// campaign-status goes by the process id detach wrote, and says RUNNING,
// FINISHED or DIED, how many runs are done and how the last one ended. The
// command is really run here, against files like the ones on the host.
func TestCampaignStatus(t *testing.T) {
	dir := t.TempDir()
	base := filepath.Join(dir, "night")
	dead := exec.Command("sh", "-c", "exit 0")
	if err := dead.Run(); err != nil {
		t.Skipf("no sh on this machine: %v", err)
	}
	status := func() CampaignState {
		t.Helper()
		out, err := exec.Command("sh", "-c", campaignStatusCmd(base)).CombinedOutput()
		if err != nil {
			t.Fatalf("%v: %s", err, out)
		}
		return parseCampaignStatus(string(out))
	}
	run := func(n int, verdict string) string {
		return fmt.Sprintf(`{"Run":%d,"Fault":"kill-leader shard 2 shard2-node1","Kind":"kill-leader","Verdict":"%s","Reason":""}`, n, verdict)
	}

	// Nothing there: it never started.
	if st := status(); st.State != StateDied || st.Done != 0 || st.Total != 0 || st.LastRun != 0 {
		t.Fatalf("no campaign: %+v", st)
	}
	// Running: this test's own process stands in for the campaign.
	write(t, base+".pid", fmt.Sprint(os.Getpid()))
	write(t, base+".runs", "3")
	write(t, base+".log", "run 1: PASS")
	write(t, filepath.Join(base, "runs.jsonl"), run(1, "PASS"))
	st := status()
	if st.State != StateRunning || st.Pid != os.Getpid() || st.Done != 1 || st.Total != 3 || st.LastRun != 1 || st.LastVerdict != "PASS" {
		t.Fatalf("running: %+v", st)
	}
	if text := st.String(); !strings.HasPrefix(text, "state: RUNNING") || !strings.Contains(text, "runs: 1 of 3\n") || !strings.Contains(text, "last run: 1 PASS\n") || !strings.Contains(text, "run 1: PASS") {
		t.Fatalf("running, as text:\n%s", text)
	}
	// Its process is gone and runs are missing: it died. The status command
	// itself names the campaign and must not be taken for it.
	write(t, base+".pid", fmt.Sprint(dead.Process.Pid))
	write(t, filepath.Join(base, "runs.jsonl"), run(1, "PASS")+"\n"+run(2, "ERROR"))
	if st := status(); st.State != StateDied || st.Done != 2 || st.Total != 3 || st.LastRun != 2 || st.LastVerdict != "ERROR" {
		t.Fatalf("died: %+v", st)
	}
	if text := status().String(); !strings.HasPrefix(text, "state: DIED") || strings.Contains(text, "RUNNING") {
		t.Fatalf("died, as text:\n%s", text)
	}
	// Gone with every run recorded: finished.
	write(t, filepath.Join(base, "runs.jsonl"), run(1, "PASS")+"\n"+run(2, "PASS")+"\n"+run(3, "FAIL"))
	if st := status(); st.State != StateFinished || st.Done != 3 || st.LastRun != 3 || st.LastVerdict != "FAIL" {
		t.Fatalf("finished: %+v", st)
	}
	if text := status().String(); !strings.HasPrefix(text, "state: FINISHED\nruns: 3 of 3\nlast run: 3 FAIL\n") {
		t.Fatalf("finished, as text:\n%s", text)
	}

	// The output alone, as it comes back over ssh.
	parsed := parseCampaignStatus("alive=0\r\npid=4711\r\ntotal=500\r\ndone=137\r\nlast=\"Run\":137 \"Verdict\":\"PASS\" \r\n==\r\n== last lines of the log\r\n")
	if parsed.State != StateDied || parsed.Pid != 4711 || parsed.Done != 137 || parsed.Total != 500 || parsed.LastRun != 137 || parsed.LastVerdict != "PASS" {
		t.Fatalf("parsed: %+v", parsed)
	}
	if cmd := campaignStatusCmd("/opt/seatsafe/results/night"); strings.Contains(cmd, "pgrep") || !strings.Contains(cmd, "kill -0") || !strings.Contains(cmd, "/opt/seatsafe/results/night.pid") {
		t.Fatalf("the status command: %s", cmd)
	}
}

// Detach writes the process id and the number of runs next to the log, and
// refuses while a campaign of that name is running.
func TestDetachWritesPidAndRefusesASecondCampaign(t *testing.T) {
	inv := filepath.Join(t.TempDir(), "inventory.yaml")
	src, _ := os.ReadFile(filepath.Join("..", "..", "deploy", "aws", "inventory.example.yaml"))
	if err := os.WriteFile(inv, src, 0o644); err != nil {
		t.Fatal(err)
	}
	f := &Fake{}
	c := newCtl(t, f)
	c.Dir = genDir(t, CampaignFiles...)
	d, err := c.Detach(context.Background(), inv, "", "night", []string{"-runs", "500", "-seed", "7"})
	if err != nil {
		t.Fatal(err)
	}
	cmds := f.On("loadgen-1")
	start := cmds[len(cmds)-1]
	if d.Pid != "/opt/seatsafe/results/night.pid" || !strings.Contains(start, "echo 500 > /opt/seatsafe/results/night.runs") ||
		!strings.Contains(start, "& echo $! > /opt/seatsafe/results/night.pid") || !strings.Contains(start, "> /opt/seatsafe/results/night.log 2>&1 < /dev/null") {
		t.Fatalf("start command: %s", start)
	}

	f = &Fake{Reply: func(_ inventory.Host, cmd string) (string, error) {
		if strings.Contains(cmd, "kill -0") {
			return "alive=1\npid=4711\ntotal=500\ndone=12\nlast=\"Run\":12 \"Verdict\":\"PASS\"\n==\n", nil
		}
		return "", nil
	}}
	c.Exec = f
	if _, err := c.Detach(context.Background(), inv, "", "night", []string{"-runs", "500"}); err == nil || !strings.Contains(err.Error(), "already running") || !strings.Contains(err.Error(), "12 of 500") {
		t.Fatalf("a second detach: %v", err)
	}
	if n := len(f.Calls()); n != 1 {
		t.Fatalf("a refused detach still ran %d commands: %v", n, f.Calls())
	}
}

// The same against a real sshd, with the real ssh and scp: set
// SEATSAFE_SSH_HOST (an address that accepts SEATSAFE_SSH_USER with the key
// SEATSAFE_SSH_KEY) to run it. It copies and fetches directories onto paths
// that exist, and starts a stand-in for a campaign the way Detach does, to
// see campaign-status call it RUNNING, then DIED, then FINISHED.
func TestSSHAgainstARealHost(t *testing.T) {
	addr := os.Getenv("SEATSAFE_SSH_HOST")
	if addr == "" {
		t.Skip("SEATSAFE_SSH_HOST is not set")
	}
	s := SSH{User: os.Getenv("SEATSAFE_SSH_USER"), Key: os.Getenv("SEATSAFE_SSH_KEY")}
	h := inventory.Host{Name: "loadgen-1", PublicIP: addr}
	ctx := context.Background()
	remote := fmt.Sprintf("/tmp/seatsafe-test-%d", os.Getpid())
	if _, err := s.Run(ctx, h, "rm -rf "+remote+" && mkdir -p "+remote+"/results"); err != nil {
		t.Fatal(err)
	}
	defer s.Run(ctx, h, "rm -rf "+remote)
	local := t.TempDir()

	// Copy a directory to a path that does not exist, then to the same path.
	write(t, filepath.Join(local, "grafana", "provisioning", "d.json"), "v1")
	for _, body := range []string{"v1", "v2"} {
		write(t, filepath.Join(local, "grafana", "provisioning", "d.json"), body)
		if err := s.Copy(ctx, h, filepath.Join(local, "grafana"), remote+"/grafana"); err != nil {
			t.Fatal(err)
		}
		out, err := s.Run(ctx, h, "cd "+remote+" && find grafana -type f | sort && cat grafana/provisioning/d.json")
		if err != nil || strings.TrimSpace(out) != "grafana/provisioning/d.json\n"+body {
			t.Fatalf("after copying the directory (%s): %q %v", body, out, err)
		}
	}

	// Fetch a worker's directory onto a path that exists, twice, and a
	// campaign's results into a directory that exists.
	if _, err := s.Run(ctx, h, fmt.Sprintf("mkdir -p %[1]s/results/run1/w0 %[1]s/results/night/run-0001 && echo first > %[1]s/results/run1/w0/summary.json && echo h > %[1]s/results/run1/w0/history.jsonl && echo f > %[1]s/results/night/run-0001/fault.txt && echo r > %[1]s/results/night/runs.jsonl", remote)); err != nil {
		t.Fatal(err)
	}
	w0 := filepath.Join(local, "run-0001", "workers", "w0")
	for try := 1; try <= 2; try++ {
		if err := s.Fetch(ctx, h, remote+"/results/run1/w0", w0); err != nil {
			t.Fatal(err)
		}
		if got := tree(t, filepath.Join(local, "run-0001")); !slices.Equal(got, []string{"workers/w0/history.jsonl=h", "workers/w0/summary.json=first"}) {
			t.Fatalf("fetch %d of a worker's directory: %v", try, got)
		}
	}
	single := filepath.Join(local, "run-0002")
	write(t, filepath.Join(single, "worker-0.txt"), "console")
	if err := s.Fetch(ctx, h, remote+"/results/run1/w0", single); err != nil {
		t.Fatal(err)
	}
	if got := tree(t, single); !slices.Equal(got, []string{"history.jsonl=h", "summary.json=first", "worker-0.txt=console"}) {
		t.Fatalf("single load generator: %v", got)
	}
	to := filepath.Join(local, "campaign", "1")
	_ = os.MkdirAll(to, 0o755)
	for try := 1; try <= 2; try++ {
		if err := s.Fetch(ctx, h, remote+"/results/night", to); err != nil {
			t.Fatal(err)
		}
		if got := tree(t, to); !slices.Equal(got, []string{"run-0001/fault.txt=f", "runs.jsonl=r"}) {
			t.Fatalf("fetch %d of the campaign's results: %v", try, got)
		}
	}

	// A stand-in campaign, started the way Detach starts one.
	base := remote + "/results/night"
	state := func() CampaignState {
		t.Helper()
		out, err := s.Run(ctx, h, campaignStatusCmd(base))
		if err != nil {
			t.Fatalf("%v: %s", err, out)
		}
		return parseCampaignStatus(out)
	}
	if _, err := s.Run(ctx, h, "rm -f "+base+"/runs.jsonl"); err != nil {
		t.Fatal(err)
	}
	if st := state(); st.State != StateDied || st.Done != 0 {
		t.Fatalf("before the start: %+v", st)
	}
	start := fmt.Sprintf("cd %s && echo 3 > %s && { nohup sleep 300 > %s 2>&1 < /dev/null & echo $! > %s; } && echo started", shq(remote), shq(base+".runs"), shq(base+".log"), shq(base+".pid"))
	if out, err := s.Run(ctx, h, start); err != nil || strings.TrimSpace(out) != "started" {
		t.Fatalf("start: %q %v", out, err)
	}
	st := state()
	if st.State != StateRunning || st.Pid == 0 || st.Total != 3 {
		t.Fatalf("while it runs: %+v", st)
	}
	line := func(n int) string { return fmt.Sprintf(`{"Run":%d,"Kind":"kill-leader","Verdict":"PASS"}`, n) }
	if _, err := s.Run(ctx, h, fmt.Sprintf("kill %d; sleep 0.3; echo %s > %s/runs.jsonl", st.Pid, shq(line(1)), shq(base))); err != nil {
		t.Fatal(err)
	}
	if st := state(); st.State != StateDied || st.Done != 1 || st.LastRun != 1 || st.LastVerdict != "PASS" {
		t.Fatalf("killed after one run of three: %+v", st)
	}
	if _, err := s.Run(ctx, h, fmt.Sprintf("echo %s >> %[3]s/runs.jsonl; echo %[2]s >> %[3]s/runs.jsonl", shq(line(2)), shq(line(3)), shq(base))); err != nil {
		t.Fatal(err)
	}
	if st := state(); st.State != StateFinished || st.Done != 3 || st.LastRun != 3 {
		t.Fatalf("with all three runs recorded: %+v", st)
	}
}
