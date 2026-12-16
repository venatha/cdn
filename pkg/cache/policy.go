package cache

import (
	"cdn/pkg/store"
	"net/http"
	"strings"
	"time"
)

const defaultTTL = time.Hour

var defaultExtensions []string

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

func parseCacheControl(h http.Header) (time.Duration, bool) {
	/*cc := h.Get("Cache-Control")
	if cc == "" {
		return 0, false
	}

	parts := strings.Fields(cc)
	fmt.Println("[CC]", parts)

	var maxAge time.Duration
	var hasMaxAge bool

	for _, p := range parts {
		p = strings.TrimSpace(p)
		if p == "no-cache" || p == "no-store" || p == "private" {
			return 0, false
		}
		if strings.HasPrefix(p, "max-age=") {
			v := strings.TrimPrefix(p, "max-age=")
			sec, err := strconv.Atoi(v)
			if err == nil && sec > 0 {
				maxAge = time.Duration(sec) * time.Second
				hasMaxAge = true
			}
		}
	}
	if hasMaxAge {
		return maxAge, true
	}
	*/
	return 0, false
}
