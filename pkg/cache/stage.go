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
	cache   *Cache
	forward func(c *filters.Context, key string) bool
}

// NewStage takes forward, which serves the request from the key's owner and returns false when this node owns it. It may be nil.
func NewStage(c *Cache, forward func(c *filters.Context, key string) bool) *Stage {
	return &Stage{cache: c, forward: forward}
}

func (s *Stage) Handle(c *filters.Context, site *store.Site, next filters.HandlerFunc) {
	s.handle(c, site, next, s.forward != nil)
}

// HandleOwner serves a request forwarded by another node without forwarding it again.
func (s *Stage) HandleOwner(c *filters.Context, site *store.Site, next filters.HandlerFunc) {
	s.handle(c, site, next, false)
}

func (s *Stage) handle(c *filters.Context, site *store.Site, next filters.HandlerFunc, forward bool) {
	cfg := site.Config.Cache
	r := c.Request

	if !cfg.Enabled || (r.Method != http.MethodGet && r.Method != http.MethodHead) {
		c.CacheStatus = "bypass"
		next(c)
		return
	}

	base := buildKey(cfg.Generation, store.NormaliseHost(r.Host), r.URL)
	c.Set("cache_key", base)

	obj, key := s.cache.Lookup(base, r)
	if obj != nil {
		defer obj.Close()
	}

	now := time.Now()
	if obj != nil && now.Before(obj.Expires) {
		c.CacheStatus = "hit"
		_ = serveObject(c.Writer, r, obj)
		return
	}

	if forward && s.forward(c, base) {
		return
	}

	if r.Method == http.MethodHead || s.cache.isPass(key) {
		c.CacheStatus = "bypass"
		next(c)
		return
	}

	swr, sie := staleWindows(obj, cfg)
	if obj != nil && now.Before(obj.Expires.Add(swr)) {
		c.CacheStatus = "updating"
		f, _ := s.startFill(site, base, key, r, obj, true)
		f.release()
		_ = serveObject(c.Writer, r, obj)
		return
	}

	f, leader := s.startFill(site, base, key, r, obj, false)
	defer f.release()

	switch {
	case !leader:
		c.CacheStatus = "hit"
	case obj != nil:
		c.CacheStatus = "expired"
	default:
		c.CacheStatus = "miss"
	}

	state := f.waitHeader()
	switch {
	case state == fillRevalidated && obj != nil:
		if leader {
			c.CacheStatus = "revalidated"
		}
		fresh := *obj
		fresh.Header, fresh.StoredAt = f.header, f.started
		_ = serveObject(c.Writer, r, &fresh)
		return
	case f.isError() && obj != nil && now.Before(obj.Expires.Add(sie)):
		c.CacheStatus = "stale"
		_ = serveObject(c.Writer, r, obj)
		return
	case state == fillPass && leader:
		c.CacheStatus = "bypass"
		if err := servePass(c.Writer, f); errors.Is(err, errFillFailed) {
			panic(http.ErrAbortHandler)
		}
		return
	case state != fillStreaming || !f.sameVariant(r.Header):
		c.CacheStatus = "bypass"
		next(c)
		return
	}

	if err := serveFill(c.Writer, r, f); errors.Is(err, errFillFailed) {
		panic(http.ErrAbortHandler)
	}
}

func (s *Stage) startFill(site *store.Site, base, key string, r *http.Request, stale *Object, background bool) (*fill, bool) {
	class := encodingClass(r.Header)
	req, cancel := fillRequest(r, class, stale)

	f, leader := s.cache.joinFill(s.cache.newFill(key+"|"+class, base, key, site, req, stale, background))
	if !leader {
		cancel()
		return f, false
	}

	go s.runFill(f, site, cancel)
	return f, true
}

func (s *Stage) runFill(f *fill, site *store.Site, cancel context.CancelFunc) {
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

	site.Proxy.ServeHTTP(f, f.req)
}

func fillRequest(r *http.Request, class string, stale *Object) (*http.Request, context.CancelFunc) {
	ctx, cancel := context.WithCancel(context.WithoutCancel(r.Context()))

	out := r.Clone(ctx)
	out.Body, out.ContentLength = http.NoBody, 0
	for _, h := range []string{"Range", "If-Range", "If-None-Match", "If-Modified-Since", "If-Match", "If-Unmodified-Since"} {
		out.Header.Del(h)
	}

	out.Header.Set("Accept-Encoding", originEncoding(class))
	if stale != nil && stale.ETag != "" {
		out.Header.Set("If-None-Match", stale.ETag)
	}
	if stale != nil && stale.LastModified != "" {
		out.Header.Set("If-Modified-Since", stale.LastModified)
	}
	return out, cancel
}
