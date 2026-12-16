package cache

import (
	"cdn/pkg/store"
	"net/http"
	"strconv"
	"strings"
	"time"
)

const (
	defaultTTL  = time.Hour
	negativeTTL = 60 * time.Second
)

var defaultExtensions []string

var explicitStatuses = map[int]bool{
	200: true, 203: true, 204: true, 206: true, 300: true, 301: true, 308: true, 404: true, 410: true,
}

type policy struct {
	cacheable      bool
	ttl            time.Duration
	swr            time.Duration
	sie            time.Duration
	mustRevalidate bool
	vary           []string
}

func evaluate(r *http.Request, status int, h http.Header, cfg store.CacheConfig) policy {
	p := policy{swr: -1, sie: -1}

	cc := parseCacheControl(h)
	if has(cc, "no-store") || has(cc, "private") || len(h.Values("Set-Cookie")) > 0 {
		return p
	}

	vary, star := parseVary(h)
	if star {
		return p
	}

	if r.Header.Get("Authorization") != "" && !has(cc, "public") && !has(cc, "s-maxage") && !has(cc, "must-revalidate") {
		return p
	}

	lifetime, explicit := explicitLifetime(cc, h)
	switch {
	case explicit && explicitStatuses[status]:
		p.ttl = lifetime - time.Duration(originAge(h))*time.Second
	case explicit:
		return p
	case !matchesExtension(r.URL.Path, cfg.Extensions):
		return p
	case status == http.StatusOK || status == http.StatusMovedPermanently:
		p.ttl = ttlFor(cfg)
	case status == http.StatusNotFound || status == http.StatusGone:
		p.ttl = negativeTTL
	default:
		return p
	}

	p.cacheable = true
	p.ttl = max(p.ttl, 0)
	p.vary = vary
	p.swr = directiveSeconds(cc, "stale-while-revalidate")
	p.sie = directiveSeconds(cc, "stale-if-error")
	p.mustRevalidate = has(cc, "must-revalidate") || has(cc, "proxy-revalidate") || has(cc, "no-cache")
	return p
}

func explicitLifetime(cc map[string]string, h http.Header) (time.Duration, bool) {
	if has(cc, "no-cache") {
		return 0, true
	}
	if v, ok := cc["s-maxage"]; ok {
		return seconds(v), true
	}
	if v, ok := cc["max-age"]; ok {
		return seconds(v), true
	}
	if v := h.Get("Expires"); v != "" {
		expires, err := http.ParseTime(v)
		if err != nil {
			return 0, true
		}
		date, err := http.ParseTime(h.Get("Date"))
		if err != nil {
			date = time.Now()
		}
		return expires.Sub(date), true
	}
	return 0, false
}

func staleWindows(obj *Object, cfg store.CacheConfig) (time.Duration, time.Duration) {
	if obj == nil {
		return 0, 0
	}

	swr, sie := obj.Swr, obj.Sie
	if obj.MustRevalidate {
		swr, sie = 0, 0
	}
	if cfg.StaleWhileRevalidate != nil {
		swr = time.Duration(*cfg.StaleWhileRevalidate) * time.Second
	}
	if cfg.StaleIfError != nil {
		sie = time.Duration(*cfg.StaleIfError) * time.Second
	}
	return max(swr, 0), max(sie, 0)
}

func parseCacheControl(h http.Header) map[string]string {
	directives := map[string]string{}
	for _, value := range h.Values("Cache-Control") {
		for _, part := range strings.Split(value, ",") {
			name, arg, _ := strings.Cut(strings.TrimSpace(part), "=")
			if name == "" {
				continue
			}
			directives[strings.ToLower(name)] = strings.Trim(arg, `"`)
		}
	}
	return directives
}

func has(cc map[string]string, directive string) bool {
	_, ok := cc[directive]
	return ok
}

func directiveSeconds(cc map[string]string, directive string) time.Duration {
	v, ok := cc[directive]
	if !ok {
		return -1
	}
	return seconds(v)
}

func seconds(v string) time.Duration {
	n, err := strconv.ParseInt(v, 10, 64)
	if err != nil || n < 0 {
		return 0
	}
	return time.Duration(n) * time.Second
}

func originAge(h http.Header) int64 {
	age, _ := strconv.ParseInt(h.Get("Age"), 10, 64)
	return max(age, 0)
}

func mergeHeader(stored, update http.Header) http.Header {
	merged := stored.Clone()
	for k, v := range update {
		switch k {
		case "Content-Length", "Content-Encoding", "Content-Range", "Transfer-Encoding":
			continue
		}
		merged[k] = v
	}
	return merged
}

func matchesExtension(path string, extensions []string) bool {
	if len(extensions) == 0 {
		extensions = defaultExtensions
	}
	for _, ext := range extensions {
		if strings.HasSuffix(path, ext) {
			return true
		}
	}
	return false
}

func ttlFor(cfg store.CacheConfig) time.Duration {
	ttl := time.Duration(cfg.DefaultTTL) * time.Second
	if ttl <= 0 {
		ttl = defaultTTL
	}
	return ttl
}
