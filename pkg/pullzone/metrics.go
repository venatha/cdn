package pullzone

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

var metricRequests = promauto.NewCounterVec(prometheus.CounterOpts{
	Name: "edge_pullzone_requests_total",
	Help: "Requests forwarded to another region's pull zone. result is ok, error or refused.",
}, []string{"region", "result"})
