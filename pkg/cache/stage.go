package cache

import (
	"cdn/pkg/filters"
	"cdn/pkg/store"
	"net/http"
)

type Stage struct {
	cache *Cache
}

func NewStage(c *Cache) *Stage {
	return &Stage{cache: c}
}

func (s *Stage) Handle(c *filters.Context, site *store.Site, next filters.HandlerFunc) {
	cfg := site.Config.Cache
	if !cfg.Enabled || c.Request.Method != http.MethodGet || !matchesExtension(c.Request.URL.Path, cfg.Extensions) {
		c.CacheStatus = "bypass"
		next(c)
		return
	}

	key := buildKey(c.Request, cfg.Generation)
	c.Set("cache_key", key)

	if obj, ok := s.cache.Get(key); ok {
		c.CacheStatus = "hit"
		_ = serve(c.Writer, obj)
		return
	}
	c.CacheStatus = "miss"

	t := &teeWriter{
		client:   c.Writer,
		header:   http.Header{},
		cache:    s.cache,
		key:      key,
		domain:   site.Config.Domain,
		maxBytes: cfg.MaxBytes,
		ttl:      ttlFor(cfg),
	}
	defer t.abort()

	site.Proxy.ServeHTTP(t, c.Request)
	t.finish()
}
