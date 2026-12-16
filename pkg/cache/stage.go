package cache

import (
	"cdn/pkg/filters"
	"cdn/pkg/store"
	"context"
	"errors"
	"net/http"
	"time"

	log "github.com/sirupsen/logrus"
)

type Stage struct {
	cache *Cache
}

func NewStage(c *Cache) *Stage {
	return &Stage{cache: c}
}

func (s *Stage) Handle(c *filters.Context, site *store.Site, next filters.HandlerFunc) {
	cfg := site.Config.Cache
	r := c.Request

	if !cfg.Enabled || (r.Method != http.MethodGet && r.Method != http.MethodHead) || !matchesExtension(r.URL.Path, cfg.Extensions) {
		c.CacheStatus = "bypass"
		next(c)
		return
	}

	key := buildKey(r, cfg.Generation)
	c.Set("cache_key", key)

	if obj, ok := s.cache.Get(key); ok {
		c.CacheStatus = "hit"
		_ = serveObject(c.Writer, r, obj)
		return
	}

	if r.Method == http.MethodHead || s.cache.isPass(key) {
		c.CacheStatus = "bypass"
		next(c)
		return
	}

	f, leader := s.cache.joinFill(key, site.Config.Domain, cfg.MaxBytes, ttlFor(cfg))
	defer f.release()

	if leader {
		c.CacheStatus = "miss"
		req, cancel := fillRequest(r)
		go s.runFill(f, site, req, cancel)
	} else {
		c.CacheStatus = "hit"
	}

	if f.waitHeader() == fillPass {
		c.CacheStatus = "bypass"
		next(c)
		return
	}

	if err := serveFill(c.Writer, r, f); errors.Is(err, errFillFailed) {
		panic(http.ErrAbortHandler)
	}
}

func (s *Stage) runFill(f *fill, site *store.Site, r *http.Request, cancel context.CancelFunc) {
	f.cancel = cancel
	f.timer = time.AfterFunc(fillIdleTimeout, cancel)

	failed := false
	defer func() {
		if p := recover(); p != nil {
			if p != http.ErrAbortHandler {
				log.WithFields(log.Fields{"key": f.key, "panic": p}).Error("Origin fill panicked")
			}
			failed = true
		}
		cancel()
		f.finish(failed)
	}()

	site.Proxy.ServeHTTP(f, r)
}

func fillRequest(r *http.Request) (*http.Request, context.CancelFunc) {
	ctx, cancel := context.WithCancel(context.WithoutCancel(r.Context()))

	out := r.Clone(ctx)
	out.Body, out.ContentLength = http.NoBody, 0
	for _, h := range []string{"Range", "If-Range", "If-None-Match", "If-Modified-Since", "If-Match", "If-Unmodified-Since"} {
		out.Header.Del(h)
	}
	return out, cancel
}
