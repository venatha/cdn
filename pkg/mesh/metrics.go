package mesh

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

var metricCertExpiry = promauto.NewGauge(prometheus.GaugeOpts{
	Name: "edge_mesh_cert_expiry_seconds",
	Help: "Seconds until this node's mesh certificate expires.",
})
