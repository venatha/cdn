package cache

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

var (
	metricCacheBytes = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "edge_cache_bytes",
		Help: "Body bytes held in the cache. tier is memory or disk.",
	}, []string{"tier"})

	metricCacheObjects = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "edge_cache_objects",
		Help: "Objects held in the cache. tier is memory or disk.",
	}, []string{"tier"})

	metricCacheDomainBytes = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "edge_cache_domain_bytes",
		Help: "Disk bytes used per domain, counted against its quota.",
	}, []string{"domain"})

	metricCacheEvictions = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "edge_cache_evictions_total",
		Help: "Objects removed from a tier. reason is capacity or quota.",
	}, []string{"tier", "reason"})

	metricCacheAdmissions = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "edge_cache_admissions_total",
		Help: "Objects stored into a tier.",
	}, []string{"tier"})

	metricCacheFills = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "edge_cache_fills_total",
		Help: "Origin fills. result is stored, revalidated, not_stored, pass or error.",
	}, []string{"result"})

	metricCacheCollapsed = promauto.NewCounter(prometheus.CounterOpts{
		Name: "edge_cache_collapsed_total",
		Help: "Requests that joined a fill already in progress instead of going to the origin.",
	})

	metricCachePurged = promauto.NewCounter(prometheus.CounterOpts{
		Name: "edge_cache_purged_objects_total",
		Help: "Objects removed (hard) or marked expired (soft) by purges.",
	})

	metricCacheDiskErrors = promauto.NewCounter(prometheus.CounterOpts{
		Name: "edge_cache_disk_errors_total",
		Help: "Failed cache disk reads or writes. The request is still served.",
	})
)
