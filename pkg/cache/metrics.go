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
		Help: "Origin fills. result is stored, revalidated, not_stored, pass, changed or error.",
	}, []string{"result"})

	metricCacheCollapsed = promauto.NewCounter(prometheus.CounterOpts{
		Name: "edge_cache_collapsed_total",
		Help: "Requests that joined a fill already in progress instead of going to the origin.",
	})

	metricCacheHotCopies = promauto.NewCounter(prometheus.CounterOpts{
		Name: "edge_cache_hot_copies_total",
		Help: "Copies of busy objects owned by another node kept in RAM on this node.",
	})

	metricCachePurged = promauto.NewCounter(prometheus.CounterOpts{
		Name: "edge_cache_purged_objects_total",
		Help: "Objects removed (hard) or marked expired (soft) by purges.",
	})

	metricCacheDiskErrors = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "edge_cache_disk_errors_total",
		Help: "Failed cache disk reads or writes. 3 within 60s fails the disk.",
	}, []string{"disk"})

	metricCacheDiskUp = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "edge_cache_disk_up",
		Help: "1 if the cache disk is in use, 0 if it has failed.",
	}, []string{"disk"})

	metricCacheDiskBytes = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "edge_cache_disk_bytes",
		Help: "Object bytes stored on the cache disk.",
	}, []string{"disk"})

	metricCacheDiskCapacity = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "edge_cache_disk_capacity_bytes",
		Help: "Byte limit of the cache disk (85% of its filesystem size).",
	}, []string{"disk"})
)
