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
	Domain           string         `json:"domain"`
	Origin           string         `json:"origin"`
	OriginSkipVerify bool           `json:"origin_skip_verify"`
	Cache            CacheConfig    `json:"cache"`
	Filters          []FilterConfig `json:"filters"`
}

type CacheConfig struct {
	Enabled    bool     `json:"enabled"`
	Extensions []string `json:"extensions"`
	DefaultTTL int      `json:"default_ttl"`
	Generation int      `json:"generation"`
	MaxBytes   int64    `json:"max_bytes"`

	StaleIfError         *int `json:"stale_if_error"`
	StaleWhileRevalidate *int `json:"stale_while_revalidate"`
}

type FilterConfig struct {
	Name    string         `json:"name"`
	Enabled bool           `json:"enabled"`
	Config  map[string]any `json:"config"`
}

type Purge struct {
	Domain string    `json:"-"`
	Paths  []string  `json:"paths"`
	At     time.Time `json:"at"`
	Soft   bool      `json:"soft"`
}
