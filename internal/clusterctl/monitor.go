package clusterctl

import (
	"context"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/quorum-crew/seatsafe/deploy/grafana"
	"github.com/quorum-crew/seatsafe/internal/inventory"
)

// The images of the monitor, the versions docker-compose.yml runs.
const (
	PrometheusImage = "prom/prometheus:v3.5.0"
	GrafanaImage    = "grafana/grafana:12.1.0"
)

// promAlias is the name Prometheus answers to on the cluster's Docker
// network, on one machine; with host networking it is localhost.
const promAlias = "prometheus"

// grafanaDatasource is the provisioned Prometheus data source; the
// dashboards refer to it by its uid.
func grafanaDatasource(inv *inventory.Inventory) string {
	url := "http://localhost:9090"
	if inv.Network != inventory.NetworkHost {
		url = "http://" + promAlias + ":9090"
	}
	return "# Written by clusterctl gen.\napiVersion: 1\ndatasources:\n  - name: Prometheus\n    uid: prometheus\n    type: prometheus\n    access: proxy\n" +
		"    url: " + url + "\n    isDefault: true\n"
}

// writeGrafana writes the Grafana provisioning for the monitor host into
// dir/grafana: the repository's dashboards, and a data source that reaches
// the monitor's Prometheus.
func writeGrafana(inv *inventory.Inventory, dir string) error {
	root := filepath.Join(dir, "grafana")
	if err := os.RemoveAll(root); err != nil {
		return err
	}
	err := fs.WalkDir(grafana.Dashboards, "provisioning/dashboards", func(p string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		b, err := grafana.Dashboards.ReadFile(p)
		if err != nil {
			return err
		}
		dst := filepath.Join(root, filepath.FromSlash(strings.TrimPrefix(p, "provisioning/")))
		if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
			return err
		}
		return os.WriteFile(dst, b, 0o644)
	})
	if err != nil {
		return err
	}
	ds := filepath.Join(root, "datasources", "prometheus.yml")
	if err := os.MkdirAll(filepath.Dir(ds), 0o755); err != nil {
		return err
	}
	return os.WriteFile(ds, []byte(grafanaDatasource(inv)), 0o644)
}

func (c *Ctl) monitorHost() (inventory.Host, error) {
	hosts := c.Inv.ByRole(inventory.Monitor)
	if len(hosts) == 0 {
		return inventory.Host{}, fmt.Errorf("the inventory has no monitor host")
	}
	return hosts[0], nil
}

// monitorContainers are the names of Prometheus' and Grafana's containers.
func (c *Ctl) monitorContainers(h inventory.Host) (prom, graf string) {
	base := c.Container(h)
	return base + "-prometheus", base + "-grafana"
}

// monitorRun returns the commands that start Prometheus, with the generated
// prometheus.yml, and Grafana, with the provisioned SeatSafe dashboard, on
// the monitor host, replacing any that run. Both restart with Docker: they
// keep nothing that an instance stop could make wrong. On one machine they
// join the cluster's Docker network and publish 9090 and 3000; with host
// networking they listen on the host.
func (c *Ctl) monitorRun(h inventory.Host) []string {
	prom, graf := c.monitorContainers(h)
	cfg := c.ConfigDir(h)
	pnet, gnet := "--network host", "--network host"
	if c.Inv.Network != inventory.NetworkHost {
		pnet = "--network " + shq(c.Inv.Network) + " --network-alias " + promAlias + " -p 9090:9090"
		gnet = "--network " + shq(c.Inv.Network) + " -p 3000:3000"
	}
	return []string{
		fmt.Sprintf("docker rm -f %s >/dev/null 2>&1; docker run -d --name %s --restart unless-stopped %s -v %s:/etc/prometheus/prometheus.yml:ro %s",
			prom, prom, pnet, shq(cfg+"/prometheus.yml"), PrometheusImage),
		fmt.Sprintf("docker rm -f %s >/dev/null 2>&1; docker run -d --name %s --restart unless-stopped %s "+
			"-e GF_AUTH_ANONYMOUS_ENABLED=true -e GF_AUTH_ANONYMOUS_ORG_ROLE=Viewer -v %s:/etc/grafana/provisioning:ro %s",
			graf, graf, gnet, shq(cfg+"/grafana"), GrafanaImage),
	}
}

// MonitorUp starts Prometheus and Grafana on the monitor host and waits
// until both answer. It returns where to find them.
func (c *Ctl) MonitorUp(ctx context.Context) (string, error) {
	h, err := c.monitorHost()
	if err != nil {
		return "", err
	}
	for _, cmd := range c.monitorRun(h) {
		if _, err := c.Exec.Run(ctx, h, cmd); err != nil {
			return "", err
		}
	}
	prom, graf := c.monitorContainers(h)
	for _, w := range []struct{ name, container, url string }{
		{"Prometheus", prom, "http://localhost:9090/-/ready"},
		{"Grafana", graf, "http://localhost:3000/api/health"},
	} {
		if err := c.waitFor(ctx, h, w.name, "docker exec "+w.container+" wget -qO- "+w.url, 2*time.Minute); err != nil {
			return "", err
		}
	}
	if c.local() {
		return "Prometheus http://localhost:9090, Grafana http://localhost:3000 (dashboards in the SeatSafe folder)", nil
	}
	addr := h.PublicIP
	if addr == "" {
		addr = h.PrivateIP
	}
	return fmt.Sprintf("Prometheus %s:9090, Grafana %s:3000 on %s; ports 9090 and 3000 are not opened by clusterctl: ssh -L 3000:localhost:3000 -L 9090:localhost:9090 %s@%s",
		h.PrivateIP, h.PrivateIP, h.Name, c.Inv.SSHUser, addr), nil
}

// MonitorDown removes the two containers. Prometheus' data goes with them.
func (c *Ctl) MonitorDown(ctx context.Context) error {
	h, err := c.monitorHost()
	if err != nil {
		return err
	}
	prom, graf := c.monitorContainers(h)
	_, err = c.Exec.Run(ctx, h, "docker rm -f "+prom+" "+graf+" >/dev/null 2>&1; true")
	return err
}

// waitFor runs check on h until it succeeds.
func (c *Ctl) waitFor(ctx context.Context, h inventory.Host, what, check string, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	for {
		_, err := c.Exec.Run(ctx, h, check)
		if err == nil || c.Dry {
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("%s on %s not ready after %v: %v", what, h.Name, timeout, err)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Second):
		}
	}
}
