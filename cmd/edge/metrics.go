package main

import (
	"cdn/pkg/filters"
	"strconv"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

var (
	metricRequests = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "edge_requests_total",
		Help: "Requests served. code is the status class, cache is hit, miss, bypass or none.",
	}, []string{"domain", "code", "cache"})

	metricResponseBytes = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "edge_response_bytes_total",
		Help: "Response body bytes sent to clients.",
	}, []string{"domain", "cache"})

	metricRequestDuration = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "edge_request_duration_seconds",
		Help:    "Time from receiving a request until the response body has been sent.",
		Buckets: []float64{.001, .005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10, 30},
	}, []string{"cache"})

	metricLoops = promauto.NewCounter(prometheus.CounterOpts{
		Name: "edge_loops_total",
		Help: "Requests refused because they had already passed through the CDN too many times.",
	})

	metricUnknownDomain = promauto.NewCounter(prometheus.CounterOpts{
		Name: "edge_unknown_domain_total",
		Help: "Requests for a Host that is not configured.",
	})
)

func recordRequest(c *filters.Context, domain string) {
	status := 0
	var bytes int64
	if c.Response != nil {
		status = c.Response.StatusCode
		bytes = c.Response.Bytes
	}

	cache := c.CacheStatus
	if cache == "" {
		cache = "none"
	}

	metricRequests.WithLabelValues(domain, codeClass(status), cache).Inc()
	metricResponseBytes.WithLabelValues(domain, cache).Add(float64(bytes))
	metricRequestDuration.WithLabelValues(cache).Observe(time.Since(c.Start).Seconds())
}

func codeClass(status int) string {
	if status < 100 || status > 599 {
		return "none"
	}
	return strconv.Itoa(status/100) + "xx"
}
