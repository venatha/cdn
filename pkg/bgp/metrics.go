package bgp

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

var (
	metricSessionUp = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "agent_bgp_session_up",
		Help: "1 if the BGP session with the neighbor is established.",
	}, []string{"neighbor"})

	metricAnnounced = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "agent_bgp_announced",
		Help: "Anycast prefixes this node currently announces.",
	})

	metricWithdrawals = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "agent_bgp_withdrawals_total",
		Help: "Times the announcements were withdrawn. reason is shutdown, edge_disconnected, edge_not_ready or no_prefixes.",
	}, []string{"reason"})
)
