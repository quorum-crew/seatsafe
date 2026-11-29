package clusterctl

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/quorum-crew/seatsafe/internal/inventory"
)

// gen writes the Grafana provisioning: the repository's dashboards as they
// are, and a data source that reaches the monitor's Prometheus.
func TestGenGrafana(t *testing.T) {
	dir := t.TempDir()
	if _, err := Gen(example(t), dir, Layout{}); err != nil {
		t.Fatal(err)
	}
	repo := filepath.Join("..", "..", "deploy", "grafana", "provisioning", "dashboards")
	for _, name := range []string{"dashboards.yml", "seatsafe-overview.json"} {
		if got, want := read(t, dir, "grafana", "dashboards", name), read(t, repo, name); got != want {
			t.Fatalf("grafana/dashboards/%s differs from the repository's", name)
		}
	}
	var dash map[string]any
	if err := json.Unmarshal([]byte(read(t, dir, "grafana", "dashboards", "seatsafe-overview.json")), &dash); err != nil {
		t.Fatal(err)
	}
	ds := read(t, dir, "grafana", "datasources", "prometheus.yml")
	for _, want := range []string{"uid: prometheus", "url: http://localhost:9090", "isDefault: true"} {
		if !strings.Contains(ds, want) {
			t.Fatalf("datasource is missing %q:\n%s", want, ds)
		}
	}

	// On one machine Grafana reaches Prometheus by its alias on the network.
	local := example(t)
	local.Executor, local.Network = inventory.ExecLocal, "seatsafe-local"
	if _, err := Gen(local, dir, Layout{}); err != nil {
		t.Fatal(err)
	}
	if ds := read(t, dir, "grafana", "datasources", "prometheus.yml"); !strings.Contains(ds, "url: http://prometheus:9090") {
		t.Fatalf("local datasource:\n%s", ds)
	}
	if _, err := os.Stat(filepath.Join(dir, "grafana", "datasources", "prometheus.yml")); err != nil {
		t.Fatal(err)
	}
}

func TestMonitorUpDown(t *testing.T) {
	f := &Fake{}
	c := newCtl(t, f)
	ctx := context.Background()
	where, err := c.MonitorUp(ctx)
	if err != nil {
		t.Fatal(err)
	}
	want := []string{
		"docker rm -f seatsafe-prometheus >/dev/null 2>&1; docker run -d --name seatsafe-prometheus --restart unless-stopped --network host " +
			"-v /opt/seatsafe/prometheus.yml:/etc/prometheus/prometheus.yml:ro " + PrometheusImage,
		"docker rm -f seatsafe-grafana >/dev/null 2>&1; docker run -d --name seatsafe-grafana --restart unless-stopped --network host " +
			"-e GF_AUTH_ANONYMOUS_ENABLED=true -e GF_AUTH_ANONYMOUS_ORG_ROLE=Viewer -v /opt/seatsafe/grafana:/etc/grafana/provisioning:ro " + GrafanaImage,
		"docker exec seatsafe-prometheus wget -qO- http://localhost:9090/-/ready",
		"docker exec seatsafe-grafana wget -qO- http://localhost:3000/api/health",
	}
	if got := f.On("monitor"); strings.Join(got, "\n") != strings.Join(want, "\n") {
		t.Fatalf("monitor up:\n%s\nwant:\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
	if len(f.Calls()) != len(want) {
		t.Fatalf("monitor up touched other hosts: %v", f.Calls())
	}
	if !strings.Contains(where, "Grafana 10.0.1.50:3000") || !strings.Contains(where, "ssh -L 3000:localhost:3000") {
		t.Fatalf("where: %s", where)
	}

	f = &Fake{}
	c.Exec = f
	if err := c.MonitorDown(ctx); err != nil {
		t.Fatal(err)
	}
	if got := f.On("monitor"); len(got) != 1 || got[0] != "docker rm -f seatsafe-prometheus seatsafe-grafana >/dev/null 2>&1; true" {
		t.Fatalf("monitor down: %q", got)
	}

	// A Prometheus that never gets ready is reported, not waited for forever.
	f = &Fake{Reply: func(_ inventory.Host, cmd string) (string, error) {
		if strings.Contains(cmd, "/-/ready") {
			return "", errors.New("connection refused")
		}
		return "", nil
	}}
	c.Exec = f
	cctx, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := c.MonitorUp(cctx); err == nil {
		t.Fatal("no error from a Prometheus that is not ready")
	}

	// No monitor host: an error, nothing run.
	f = &Fake{}
	c.Exec = f
	inv := *c.Inv
	inv.Hosts = nil
	for _, h := range c.Inv.Hosts {
		if h.Role != inventory.Monitor {
			inv.Hosts = append(inv.Hosts, h)
		}
	}
	c.Inv = &inv
	if _, err := c.MonitorUp(ctx); err == nil || !strings.Contains(err.Error(), "no monitor host") || len(f.Calls()) != 0 {
		t.Fatalf("%v, %v", err, f.Calls())
	}
}

// On one machine the monitor joins the cluster's Docker network, Prometheus
// as "prometheus", and publishes its ports.
func TestMonitorLocal(t *testing.T) {
	inv, err := inventory.Load(filepath.Join("..", "..", "deploy", "aws", "inventory.local.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	f := &Fake{}
	c, err := New(inv, "gen", f)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.MonitorUp(context.Background()); err != nil {
		t.Fatal(err)
	}
	got := strings.Join(f.On("monitor"), "\n")
	for _, want := range []string{
		"docker run -d --name ss-monitor-prometheus --restart unless-stopped --network seatsafe-local --network-alias prometheus -p 9090:9090 -v ",
		"/monitor/prometheus.yml:/etc/prometheus/prometheus.yml:ro",
		"docker run -d --name ss-monitor-grafana --restart unless-stopped --network seatsafe-local -p 3000:3000 ",
		"/monitor/grafana:/etc/grafana/provisioning:ro",
	} {
		if !strings.Contains(got, want) {
			t.Fatalf("missing %q in\n%s", want, got)
		}
	}
}
