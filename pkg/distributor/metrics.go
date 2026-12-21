package distributor

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

var (
	metricVersion = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "distributor_config_version",
		Help: "Latest compiled config version.",
	})
	metricPromotedVersion = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "distributor_promoted_version",
		Help: "Config version running outside canary regions.",
	})
	metricVersionsWaiting = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "distributor_versions_waiting",
		Help: "Versions compiled but not yet promoted beyond canary regions.",
	})
	metricRolloutHalted = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "distributor_rollout_halted",
		Help: "1 while promotion is halted by staff.",
	})
	metricVersions = promauto.NewCounter(prometheus.CounterOpts{
		Name: "distributor_config_versions_total",
		Help: "Config versions created.",
	})
	metricCompileDuration = promauto.NewHistogram(prometheus.HistogramOpts{
		Name:    "distributor_compile_duration_seconds",
		Help:    "Time to compile config from the database, including when nothing changed.",
		Buckets: prometheus.DefBuckets,
	})
	metricAgents = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "distributor_agents",
		Help: "Connected agents.",
	})
	metricUpdatesSent = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "distributor_updates_sent_total",
		Help: "Updates sent to agents. kind is snapshot, delta, purge, purge_reset, members, routing, regions or mesh.",
	}, []string{"kind"})
)
