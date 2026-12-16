package store

import (
	"cdn/pkg/filters"
	"net/http/httputil"
	"net/url"
)

type Site struct {
	Config      DomainConfig
	Origin      *url.URL
	Proxy       *httputil.ReverseProxy
	ReqFilters  []filters.RequestFilter
	RespFilters []filters.ResponseFilter
}

type DomainConfig struct {
	Domain           string         `json:"domain"`
	Origin           string         `json:"origin"`
	OriginSkipVerify bool           `json:"origin_skip_verify"`
	Filters          []FilterConfig `json:"filters"`
}

type FilterConfig struct {
	Name    string         `json:"name"`
	Enabled bool           `json:"enabled"`
	Config  map[string]any `json:"config"`
}
