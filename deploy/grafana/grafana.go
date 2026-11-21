// Package grafana holds the Grafana provisioning of the SeatSafe dashboards,
// so that tools can install them without a checkout of the repository
// (clusterctl monitor, run from the image on a load generator host).
// docker-compose.yml mounts the same directory.
package grafana

import "embed"

// Dashboards is provisioning/dashboards: the dashboard provider
// (dashboards.yml) and the dashboards it loads.
//
//go:embed provisioning/dashboards
var Dashboards embed.FS
