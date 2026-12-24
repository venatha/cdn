package pullzone

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

var metricRequests = promauto.NewCounterVec(prometheus.CounterOpts{
	Name: "edge_pullzone_requests_total",
	Help: "Requests forwarded to another region's pull zone. result is ok, error or refused.",
}, []string{"region", "result"})

var metricUp = promauto.NewGaugeVec(prometheus.GaugeOpts{
	Name: "edge_pullzone_up",
	Help: "Whether another region's pull zone answers probes.",
}, []string{"region"})

var metricRtt = promauto.NewGaugeVec(prometheus.GaugeOpts{
	Name: "edge_pullzone_rtt_seconds",
	Help: "Median probe round trip to another region's pull zone over the last minute.",
}, []string{"region"})
