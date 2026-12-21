package ring

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

var metricMembers = promauto.NewGauge(prometheus.GaugeOpts{
	Name: "edge_ring_members",
	Help: "Ready edge nodes in this region's hash ring, including this one.",
})
