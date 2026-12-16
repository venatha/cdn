package cache

import (
	"cdn/pkg/filters"
	"cdn/pkg/store"
	"crypto/sha256"
	"encoding/hex"
	"net/http"
	"strconv"
	"strings"
	"time"

	log "github.com/sirupsen/logrus"
)

const (
	maxCacheBodySize = 10 << 20
	defaultTTL       = time.Hour
)

var defaultExtensions []string

type Stage struct {
	cache *HybridCache
}

func NewStage(hc *HybridCache) *Stage {
	return &Stage{cache: hc}
}

func (s *Stage) Handle(c *filters.Context, cfg store.CacheConfig, next filters.HandlerFunc) {
	if !cfg.Enabled || c.Request.Method != http.MethodGet || !matchesExtension(c.Request.URL.Path, cfg.Extensions) {
		c.CacheStatus = "bypass"
		next(c)
		return
	}

	key := buildKey(c.Request, cfg.Generation)
	c.Set("cache_key", key)

	if status, header, body, ok := s.cache.Get(key); ok {
		log.Println("[HIT] ", key)
		c.CacheStatus = "hit"

		c.Response = &filters.Response{
			StatusCode: status,
			Header:     header.Clone(),
			Body:       body,
		}
		next(c)
		return
	}
	log.Println("[MISS] ", key)
	c.CacheStatus = "miss"

	c.CaptureLimit = maxCacheBodySize
	next(c)

	if c.Response == nil || c.Response.StatusCode != http.StatusOK || !c.Response.Captured {
		return
	}

	_, _ = parseCacheControl(c.Response.Header)

	ttl := time.Duration(cfg.DefaultTTL) * time.Second
	if ttl <= 0 {
		ttl = defaultTTL
	}

	s.cache.Set(key, c.Response.StatusCode, c.Response.Header.Clone(), c.Response.Body, ttl)
}

func buildKey(r *http.Request, generation int) string {
	key := strconv.Itoa(generation) + ":" + r.Host + r.URL.Path + "?" + r.URL.Query().Encode()
	hashSum := sha256.Sum256([]byte(key))
	return hex.EncodeToString(hashSum[:])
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
