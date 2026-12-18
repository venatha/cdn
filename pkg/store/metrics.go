package store

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

var (
	metricConfigReloads = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "edge_config_reloads_total",
		Help: "Config versions received from the agent. result is applied or error (rejected, previous version kept).",
	}, []string{"result"})

	metricConfigVersion = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "edge_config_version",
		Help: "Currently applied config version.",
	})

	metricConfigDomains = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "edge_config_domains",
		Help: "Domains in the currently applied config.",
	})

	metricConfigLastReload = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "edge_config_last_reload_timestamp_seconds",
		Help: "Unix time of the last successfully applied config.",
	})

	metricPurges = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "edge_purges_total",
		Help: "Purges received from the agent. result is applied, unknown_domain, duplicate or reset.",
	}, []string{"result"})

	metricOriginDuration = promauto.NewHistogram(prometheus.HistogramOpts{
		Name:    "edge_origin_duration_seconds",
		Help:    "Time from sending a request to the origin until its response headers arrive.",
		Buckets: []float64{.005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10, 30},
	})

	metricOriginBytes = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "edge_origin_bytes_total",
		Help: "Response body bytes read from origins.",
	}, []string{"domain"})

	metricOriginErrors = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "edge_origin_errors_total",
		Help: "Origin requests that failed (connect errors, timeouts, resets) and were answered with 502.",
	}, []string{"domain"})
)
