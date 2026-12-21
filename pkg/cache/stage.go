package cache

import (
	"cdn/pkg/filters"
	"cdn/pkg/peer"
	"cdn/pkg/pullzone"
	"cdn/pkg/store"
	"context"
	"errors"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	log "github.com/sirupsen/logrus"
)

type Stage struct {
	cache *Cache
	peers *peer.Client
	zones *pullzone.Client
}

// NewStage takes the peer client used to reach each key's owner, nil when this node serves every key,
// and the pull-zone client used for domains this region doesn't cache.
func NewStage(c *Cache, peers *peer.Client, zones *pullzone.Client) *Stage {
	return &Stage{cache: c, peers: peers, zones: zones}
}

func (s *Stage) Handle(c *filters.Context, site *store.Site, next filters.HandlerFunc) {
	if !s.zones.Local(site.Config.Regions) {
		s.serveRemote(c, site, next)
		return
	}
	s.handle(c, site, next, false)
}

// HandleMesh serves a request forwarded by another region, which is never forwarded to a third.
// If this region doesn't cache the domain (e.g. config differs during a rollout) it goes to the origin.
func (s *Stage) HandleMesh(c *filters.Context, site *store.Site, next filters.HandlerFunc) {
	if !s.zones.Local(site.Config.Regions) {
		c.CacheStatus = "bypass"
		next(c)
		return
	}
	s.handle(c, site, next, false)
}

// HandleOwner serves a request forwarded by another node without forwarding it again.
func (s *Stage) HandleOwner(c *filters.Context, site *store.Site, next filters.HandlerFunc) {
	h := c.Request.Header
	switch {
	case h.Get(peer.HeaderChunk) != "":
		s.serveChunkRequest(c, site)
	case h.Get(peer.HeaderInvalidate) != "":
		s.cache.removeKey(h.Get(peer.HeaderInvalidate))
		c.CacheStatus = "purged"
		c.Writer.WriteHeader(http.StatusNoContent)
	default:
		s.handle(c, site, next, true)
	}
}

// handle serves the request from the cache. fromPeer is set for requests forwarded by another node, which are never forwarded again
// and get chunked objects back as headers plus chunk 0.
func (s *Stage) handle(c *filters.Context, site *store.Site, next filters.HandlerFunc, fromPeer bool) {
	cfg := site.Config.Cache
	r := c.Request

	if !cfg.Enabled || (r.Method != http.MethodGet && r.Method != http.MethodHead) {
		c.CacheStatus = "bypass"
		next(c)
		return
	}

	forward := s.peers != nil && !fromPeer
	base := buildKey(cfg.Generation, store.NormaliseHost(r.Host), r.URL)
	c.Set("cache_key", base)
	hot := forward && r.Method == http.MethodGet && s.cache.hot.hit(base)

	obj, key := s.cache.Lookup(base, r)
	if obj != nil {
		defer obj.Close()
	}

	now := time.Now()
	if obj != nil && now.Before(obj.Expires) {
		c.CacheStatus = "hit"
		c.Set("cache_ttl", time.Until(obj.Expires))
		s.serveEntry(c, site, base, key, obj, fromPeer)
		return
	}

	if forward && s.forwardTo(c, site, base, hot && r.Header.Get("Range") == "") {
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
		s.serveEntry(c, site, base, key, obj, fromPeer)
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
		s.serveEntry(c, site, base, key, &fresh, fromPeer)
		return
	case f.isError() && obj != nil && now.Before(obj.Expires.Add(sie)):
		c.CacheStatus = "stale"
		s.serveEntry(c, site, base, key, obj, fromPeer)
		return
	case state == fillPass && leader && !f.partial:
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

	if f.total > 0 {
		m := manifest{base: base, key: f.entry.key, header: f.header, storedAt: f.started, length: f.total, validator: validator(f.header)}
		first := &fillReader{f: f}
		if fromPeer {
			sendManifest(c, m, first)
		} else {
			s.serveChunked(c, site, m, io.NopCloser(first))
		}
		return
	}

	if err := serveFill(c.Writer, r, f); errors.Is(err, errFillFailed) {
		panic(http.ErrAbortHandler)
	}
}

// serveEntry serves a stored object, which may be the manifest and chunk 0 of a chunked object.
func (s *Stage) serveEntry(c *filters.Context, site *store.Site, base, key string, obj *Object, fromPeer bool) {
	if obj.Length == 0 {
		_ = serveObject(c.Writer, c.Request, obj)
		return
	}

	m := manifestOf(base, key, obj)
	first := objectReader(obj, 0)
	if fromPeer {
		sendManifest(c, m, first)
		return
	}
	s.serveChunked(c, site, m, io.NopCloser(first))
}

func (s *Stage) startFill(site *store.Site, base, key string, r *http.Request, stale *Object, background bool) (*fill, bool) {
	class := encodingClass(r.Header)
	req, cancel := fillRequest(r, class, stale)

	req.Header.Set("Range", "bytes=0-"+strconv.Itoa(chunkSize-1))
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
	for h := range out.Header {
		if strings.HasPrefix(h, "X-Cdn-") {
			out.Header.Del(h)
		}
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
