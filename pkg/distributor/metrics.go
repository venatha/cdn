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
		Help: "Updates sent to agents. kind is snapshot, delta, purge or purge_reset.",
	}, []string{"kind"})
)
