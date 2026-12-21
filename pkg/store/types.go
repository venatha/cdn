package store

import (
	"cdn/pkg/filters"
	"net/http/httputil"
	"net/url"
	"time"
)

type Site struct {
	Config      DomainConfig
	Origin      *url.URL
	Proxy       *httputil.ReverseProxy
	ReqFilters  []filters.RequestFilter
	RespFilters []filters.ResponseFilter
	LogFilters  []filters.ResponseFilter
}

type DomainConfig struct {
	Domain           string
	Regions          []string
	Origin           string
	OriginHostHeader string
	OriginSkipVerify bool
	Cache            CacheConfig
	Filters          []FilterConfig
}

type CacheConfig struct {
	Enabled    bool
	Extensions []string
	DefaultTTL int
	Generation int64
	MaxBytes   int64

	StaleIfError         *int
	StaleWhileRevalidate *int
}

type FilterConfig struct {
	Name    string
	Enabled bool
	Config  map[string]any
}

type Purge struct {
	Domain string
	Urls   []string
	At     time.Time
	Soft   bool
}
