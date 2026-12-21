package peer

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

var metricPeerRequests = promauto.NewCounterVec(prometheus.CounterOpts{
	Name: "edge_peer_requests_total",
	Help: "Requests forwarded to the owning node. result is ok, error, draining or refused.",
}, []string{"peer", "result"})
