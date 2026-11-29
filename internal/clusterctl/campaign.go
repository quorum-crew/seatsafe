package clusterctl

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/quorum-crew/seatsafe/internal/chaos"
	"github.com/quorum-crew/seatsafe/internal/inventory"
)

// Mix is the fault mix of a campaign on real machines: the Compose
// campaign's (kill, pause and partition the leader of a shard and of the
// coordinator, with no-fault controls) and an outage of a whole zone.
// Eighteen runs give two of each.
var Mix = append(append([]chaos.Step(nil), chaos.Mix...), chaos.Step{Kind: chaos.AZOutage})

// CampaignOptions are the knobs of a campaign.
type CampaignOptions struct {
	Runs         int
	Seed         uint64
	Rate         float64       // orders per second over all load generators; 0 means 300
	Duration     time.Duration // load per run; 0 means 30 s
	Plan         []chaos.Step  // nil means Mix
	Out          string        // local directory; a campaign found there is resumed
	ResetEvery   int           // 0 means 5
	ClockDefault time.Duration // widening when a host's clock cannot be read; 0 means 5 ms
	CheckTimeout time.Duration
	StopOnFail   bool
}

// Campaign runs a chaos campaign against the cluster: every run is a load
// on all load generator hosts with one fault of the plan, checked by the
// audit and the Porcupine bookings verdict. It is resumable: runs already
// recorded in Out are not run again. Whatever a killed run left on the nodes
// (a partition, a paused container) is removed first.
func (c *Ctl) Campaign(ctx context.Context, o CampaignOptions) ([]chaos.Result, error) {
	if o.Rate <= 0 {
		o.Rate = 300
	}
	if o.Duration <= 0 {
		o.Duration = 30 * time.Second
	}
	if o.Plan == nil {
		o.Plan = Mix
	}
	if o.ResetEvery <= 0 {
		o.ResetEvery = 5
	}
	if o.ClockDefault <= 0 {
		o.ClockDefault = 5 * time.Millisecond
	}
	if o.CheckTimeout <= 0 {
		o.CheckTimeout = 2 * time.Minute
	}
	UseLayout(c.Inv)
	// Everything a run reads has to be there before the first one: a
	// campaign without its shard map runs to the end and measures nothing.
	if !c.Dry {
		if err := c.checkCampaignFiles(); err != nil {
			return nil, err
		}
		if err := c.checkLoadgenFiles(ctx); err != nil {
			return nil, fmt.Errorf("campaign: %w", err)
		}
	}
	remote := &Remote{C: c, Loader: c.ChaosLoader(o.ClockDefault)}
	if err := remote.Cleanup(ctx); err != nil {
		return nil, fmt.Errorf("cleaning up before the campaign: %w", err)
	}
	// A partition, a pause and a kill are healed by the chaos package even
	// on Ctrl-C; this is for whatever else goes wrong.
	defer func() { _ = remote.Cleanup(context.Background()) }()
	title := fmt.Sprintf("# Chaos campaign\n\nseed %d, %v load at %.0f orders/s (flash) from %d load generator host(s), 20%% cross-shard, 5 browses/s; %d shard(s) of %d node(s), zones %s\n\n",
		o.Seed, o.Duration, o.Rate, len(c.Inv.ByRole(inventory.Loadgen)), len(c.Inv.Shards()), len(c.Inv.Group(0)), strings.Join(c.Inv.Zones(), ", "))
	return chaos.Campaign(ctx, &chaos.Cluster{Remote: remote}, chaos.Config{
		Runs: o.Runs, ResetEvery: o.ResetEvery, Seed: o.Seed, Plan: o.Plan,
		InjectAfter: [2]time.Duration{5 * time.Second, 15 * time.Second}, FaultFor: [2]time.Duration{5 * time.Second, 15 * time.Second},
		HealTimeout: 2 * time.Minute, Workload: "flash", Rate: o.Rate, Duration: max(o.Duration, 35*time.Second),
		CrossShardFrac: 0.2, BrowseRate: 5, Linearizable: true, CheckTimeout: o.CheckTimeout, WidenFor: ReadWiden,
		ShardMap:  filepath.Join(c.Dir, "shardmap.json"),
		HoldDrain: chaos.DefaultHoldDrain, Resume: true, Out: o.Out, Title: title, StopOnFail: o.StopOnFail, Logf: c.Logf,
	})
}

// ChaosCluster returns the cluster of c as the chaos tool's target: faults
// go to its hosts and the load runs on its load generator hosts. cmd/chaos
// uses it for -inventory.
func (c *Ctl) ChaosCluster(clockDefault time.Duration) (*chaos.Cluster, *Remote) {
	UseLayout(c.Inv)
	r := &Remote{C: c, Loader: c.ChaosLoader(clockDefault)}
	return &chaos.Cluster{Remote: r}, r
}

// Detached describes a campaign started on the first load generator host.
type Detached struct {
	Host    inventory.Host
	Dir     string // the campaign's directory on that host
	Log     string
	Pid     string // the file holding the campaign's process id
	Command string
}

func (c *Ctl) campaignHost() (inventory.Host, error) {
	hosts := c.Inv.ByRole(inventory.Loadgen)
	if len(hosts) == 0 {
		return inventory.Host{}, fmt.Errorf("the inventory has no loadgen host")
	}
	return hosts[0], nil
}

// CampaignFiles are the files of the gen directory that a campaign reads,
// wherever it runs: layout.json says which hosts are the cluster, and
// shardmap.json says which shard owns a seat, without which no order can be
// matched to the faulted group and no client-side failover is measured.
var CampaignFiles = []string{"layout.json", "shardmap.json"}

// checkCampaignFiles reports the first of CampaignFiles missing from the
// gen directory. A campaign does not start without them: it would run, and
// record a failover of -1 for every fault.
func (c *Ctl) checkCampaignFiles() error {
	for _, name := range CampaignFiles {
		path := filepath.Join(c.Dir, name)
		if st, err := os.Stat(path); err != nil || st.IsDir() || st.Size() == 0 {
			return fmt.Errorf("a campaign needs %s (the gen directory is %s): run clusterctl gen and push; a detached campaign gets it from clusterctl campaign -detach", filepath.ToSlash(path), filepath.ToSlash(c.Dir))
		}
	}
	return nil
}

// checkLoadgenFiles checks, on every load generator host, what push puts
// there for the load: the shard map and a seed file per shard.
func (c *Ctl) checkLoadgenFiles(ctx context.Context) error {
	shards := c.Inv.Shards()
	return each(c.Inv.ByRole(inventory.Loadgen), func(h inventory.Host) error {
		cfg := c.ConfigDir(h)
		tests := []string{"test -s " + shq(cfg+"/shardmap.json")}
		for _, s := range shards {
			tests = append(tests, "test -s "+shq(fmt.Sprintf("%s/seed/shard%d.json", cfg, s)))
		}
		if _, err := c.Exec.Run(ctx, h, strings.Join(tests, " && ")); err != nil {
			return fmt.Errorf("its shard map or a seed file is missing under %s: run clusterctl push (%v)", cfg, err)
		}
		return nil
	})
}

// detachFile is one file Detach puts on the campaign host.
type detachFile struct {
	Local, Remote string
}

// detachFiles lists everything a detached campaign reads on its host that
// has to be copied there, given the rewritten inventory and, if it is to be
// copied, the ssh key:
//
//	<cfg>/inventory.yaml      the hosts (cmd/clusterctl loads it first)
//	<cfg>/gen/layout.json     which of them are the cluster (ReadLayout)
//	<cfg>/gen/shardmap.json   which shard owns a seat (Campaign's ShardMap)
//	<cfg>/ssh_key             named by that inventory; ssh uses it for every host
//
// The clusterctl binary, <cfg>/bin/clusterctl, is taken out of the image on
// the host, and the load generator's own files (<cfg>/shardmap.json and
// <cfg>/seed) are put there by push; Campaign checks those.
func (c *Ctl) detachFiles(cfg, inventoryFile, keyFile string) []detachFile {
	files := []detachFile{{inventoryFile, cfg + "/inventory.yaml"}}
	for _, name := range CampaignFiles {
		files = append(files, detachFile{filepath.Join(c.Dir, name), cfg + "/gen/" + name})
	}
	if keyFile != "" {
		files = append(files, detachFile{expandHome(keyFile), cfg + "/ssh_key"})
	}
	return files
}

// Detach starts a campaign on the first load generator host, so it runs
// unattended inside the cluster's network: the clusterctl of the cluster's
// own image is put next to the config, with everything detachFiles lists,
// and started under nohup, its process id written next to its log. name is
// the campaign's directory under the host's results; args are the
// campaign's own flags.
//
// The ssh key is copied only if keyFile is given: the campaign needs a key
// that every host accepts, and whether the cluster's key may be on a load
// generator host is the owner's call.
//
// It refuses while a campaign of that name is still running there.
func (c *Ctl) Detach(ctx context.Context, inventoryFile, keyFile, name string, args []string) (*Detached, error) {
	h, err := c.campaignHost()
	if err != nil {
		return nil, err
	}
	if !c.Dry {
		if err := c.checkCampaignFiles(); err != nil {
			return nil, err
		}
		if st, err := c.CampaignState(ctx, name); err == nil && st.State == StateRunning {
			return nil, fmt.Errorf("campaign %q is already running on %s (pid %d, %d of %d runs done): wait for it, or stop it there first", name, h.Name, st.Pid, st.Done, st.Total)
		}
	}
	cfg := c.ConfigDir(h)
	base := cfg + "/results/" + name
	d := &Detached{Host: h, Dir: base, Log: base + ".log", Pid: base + ".pid"}
	b, err := os.ReadFile(inventoryFile)
	if err != nil {
		return nil, err
	}
	// On that host the key is next to the inventory.
	var lines []string
	for _, line := range strings.Split(strings.ReplaceAll(string(b), "\r\n", "\n"), "\n") {
		if strings.HasPrefix(line, "ssh_key:") {
			line = "ssh_key: " + cfg + "/ssh_key"
		}
		lines = append(lines, line)
	}
	tmp, err := os.MkdirTemp("", "clusterctl")
	if err != nil {
		return nil, err
	}
	defer os.RemoveAll(tmp)
	inv := filepath.Join(tmp, "inventory.yaml")
	if err := os.WriteFile(inv, []byte(strings.Join(lines, "\n")), 0o600); err != nil {
		return nil, err
	}
	if _, err := c.Exec.Run(ctx, h, "mkdir -p "+shq(cfg+"/bin")+" "+shq(cfg+"/gen")+" "+shq(cfg+"/results")); err != nil {
		return nil, err
	}
	for _, f := range c.detachFiles(cfg, inv, keyFile) {
		if err := c.Exec.Copy(ctx, h, f.Local, f.Remote); err != nil {
			return nil, fmt.Errorf("copying %s to %s: %w", filepath.ToSlash(f.Local), h.Name, err)
		}
	}
	if keyFile != "" {
		if _, err := c.Exec.Run(ctx, h, "chmod 600 "+shq(cfg+"/ssh_key")); err != nil {
			return nil, err
		}
	}
	// The binary of the image the cluster runs: the same build, for Linux.
	if _, err := c.Exec.Run(ctx, h, fmt.Sprintf("docker rm -f ss-extract >/dev/null 2>&1; docker create --name ss-extract %s >/dev/null && docker cp ss-extract:/usr/local/bin/clusterctl %s && docker rm ss-extract >/dev/null",
		shq(c.Inv.Image), shq(cfg+"/bin/clusterctl"))); err != nil {
		return nil, err
	}
	// Everything the campaign will read is there, or it is not started.
	need := []string{cfg + "/bin/clusterctl", cfg + "/inventory.yaml", cfg + "/ssh_key"}
	for _, name := range CampaignFiles {
		need = append(need, cfg+"/gen/"+name)
	}
	for _, path := range need {
		if _, err := c.Exec.Run(ctx, h, "test -s "+shq(path)); err != nil && !c.Dry {
			if path == cfg+"/ssh_key" {
				return nil, fmt.Errorf("%s has no %s: the campaign needs a key every host accepts; put one there or pass -copy-key", h.Name, path)
			}
			return nil, fmt.Errorf("%s has no %s after the copy: the campaign was not started (%v)", h.Name, path, err)
		}
	}
	run := []string{cfg + "/bin/clusterctl", "-inventory", cfg + "/inventory.yaml", "-dir", cfg + "/gen", "-ssh-private", "campaign", "-out", d.Dir}
	run = append(run, args...)
	for i, a := range run {
		run[i] = shq(a)
	}
	d.Command = strings.Join(run, " ")
	total := "0"
	for i, a := range args {
		if a == "-runs" && i+1 < len(args) {
			total = args[i+1]
		}
	}
	_, err = c.Exec.Run(ctx, h, fmt.Sprintf("cd %s && echo %s > %s && { nohup %s > %s 2>&1 < /dev/null & echo $! > %s; } && echo started",
		shq(cfg), shq(total), shq(base+".runs"), d.Command, shq(d.Log), shq(d.Pid)))
	return d, err
}

// States of a detached campaign.
const (
	StateRunning  = "RUNNING"  // its process is alive
	StateFinished = "FINISHED" // its process is gone and every run it was asked for is recorded
	StateDied     = "DIED"     // its process is gone with runs missing (killed, crashed, stopped on a failure, or never started)
)

// CampaignState is what campaign-status found on the campaign host.
type CampaignState struct {
	State       string
	Pid         int
	Done, Total int    // runs recorded, and runs asked for (0 = not known)
	LastRun     int    // the last recorded run, 0 if none
	LastVerdict string // its verdict
	Rest        string // the end of the log and the summary so far
}

// campaignStatusCmd is the command that reports on a detached campaign. It
// goes by the process id that Detach wrote: a search of the process list
// for the campaign's command line would find the shell running the search.
func campaignStatusCmd(base string) string {
	q := shq
	return strings.Join([]string{
		"pid=$(cat " + q(base+".pid") + " 2>/dev/null)",
		"if [ -n \"$pid\" ] && kill -0 \"$pid\" 2>/dev/null; then echo alive=1; else echo alive=0; fi",
		"echo pid=$pid",
		"echo total=$(cat " + q(base+".runs") + " 2>/dev/null)",
		"echo done=$(grep -c . " + q(base+"/runs.jsonl") + " 2>/dev/null)",
		"echo last=$(tail -n 1 " + q(base+"/runs.jsonl") + " 2>/dev/null | grep -o '\"Run\":[0-9]*\\|\"Verdict\":\"[A-Z]*\"' | tr '\\n' ' ')",
		"echo ==",
		"echo '== last lines of the log'",
		"tail -n 8 " + q(base+".log") + " 2>/dev/null",
		"echo",
		"echo '== summary so far'",
		"cat " + q(base+"/summary.md") + " 2>/dev/null || echo 'no run has finished yet'",
	}, "; ")
}

// parseCampaignStatus reads campaignStatusCmd's output.
func parseCampaignStatus(out string) CampaignState {
	var st CampaignState
	alive := false
	head, rest, _ := strings.Cut(strings.ReplaceAll(out, "\r\n", "\n"), "\n==\n")
	st.Rest = rest
	for _, line := range strings.Split(head, "\n") {
		k, v, ok := strings.Cut(strings.TrimSpace(line), "=")
		if !ok {
			continue
		}
		v = strings.TrimSpace(v)
		switch k {
		case "alive":
			alive = v == "1"
		case "pid":
			st.Pid, _ = strconv.Atoi(v)
		case "total":
			st.Total, _ = strconv.Atoi(v)
		case "done":
			st.Done, _ = strconv.Atoi(v)
		case "last":
			for _, f := range strings.Fields(v) {
				name, val, _ := strings.Cut(f, ":")
				switch strings.Trim(name, `"`) {
				case "Run":
					st.LastRun, _ = strconv.Atoi(val)
				case "Verdict":
					st.LastVerdict = strings.Trim(val, `"`)
				}
			}
		}
	}
	switch {
	case alive:
		st.State = StateRunning
	case st.Total > 0 && st.Done >= st.Total:
		st.State = StateFinished
	default:
		st.State = StateDied
	}
	return st
}

// String is what campaign-status prints.
func (st CampaignState) String() string {
	var b strings.Builder
	switch st.State {
	case StateRunning:
		fmt.Fprintf(&b, "state: RUNNING (pid %d)\n", st.Pid)
	case StateFinished:
		b.WriteString("state: FINISHED\n")
	default:
		b.WriteString("state: DIED (its process is gone and runs are missing; start it again with the same -name to resume)\n")
	}
	total := "?"
	if st.Total > 0 {
		total = strconv.Itoa(st.Total)
	}
	fmt.Fprintf(&b, "runs: %d of %s\n", st.Done, total)
	if st.LastRun > 0 {
		fmt.Fprintf(&b, "last run: %d %s\n", st.LastRun, st.LastVerdict)
	} else {
		b.WriteString("last run: none yet\n")
	}
	b.WriteString("\n" + st.Rest)
	return b.String()
}

// CampaignState reports on a detached campaign: whether it is running, has
// finished or died, how many of its runs are done, and the last one's verdict.
func (c *Ctl) CampaignState(ctx context.Context, name string) (CampaignState, error) {
	h, err := c.campaignHost()
	if err != nil {
		return CampaignState{}, err
	}
	out, err := c.Exec.Run(ctx, h, campaignStatusCmd(c.ConfigDir(h)+"/results/"+name))
	if err != nil {
		return CampaignState{}, err
	}
	return parseCampaignStatus(out), nil
}

// CampaignStatus is CampaignState as text.
func (c *Ctl) CampaignStatus(ctx context.Context, name string) (string, error) {
	st, err := c.CampaignState(ctx, name)
	if err != nil {
		return "", err
	}
	return st.String(), nil
}

// FetchResults copies a directory under the first load generator host's
// results to this machine. Files already there are replaced.
func (c *Ctl) FetchResults(ctx context.Context, name, local string) error {
	h, err := c.campaignHost()
	if err != nil {
		return err
	}
	return c.Exec.Fetch(ctx, h, c.ConfigDir(h)+"/results/"+name, local)
}
