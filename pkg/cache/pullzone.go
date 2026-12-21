package cache

import (
	"cdn/pkg/filters"
	"cdn/pkg/peer"
	"cdn/pkg/store"
	"context"
	"errors"
	"io"
	"net/http"

	log "github.com/sirupsen/logrus"
)

// serveRemote serves a domain this region doesn't cache from the nearest pull zone, or from the origin without caching
// when the request isn't cacheable or no pull zone can serve it.
func (s *Stage) serveRemote(c *filters.Context, site *store.Site, next filters.HandlerFunc) {
	r := c.Request
	if !site.Config.Cache.Enabled || (r.Method != http.MethodGet && r.Method != http.MethodHead) {
		c.CacheStatus = "bypass"
		next(c)
		return
	}

	resp, err := s.zones.Fetch(r, site.Config.Regions)
	if err != nil {
		return
	}
	if resp == nil {
		c.CacheStatus = "bypass"
		next(c)
		return
	}
	defer resp.Body.Close()

	c.CacheStatus = resp.Header.Get(peer.HeaderCache)
	resp.Header.Del(peer.HeaderCache)
	h := c.Writer.Header()
	for k, v := range resp.Header {
		h[k] = v
	}
	c.Writer.WriteHeader(resp.StatusCode)
	if _, err := io.Copy(c.Writer, resp.Body); err != nil {
		if !errors.Is(err, context.Canceled) && r.Context().Err() == nil {
			log.WithFields(log.Fields{"request_id": c.RequestId}).WithError(err).Error("Pull zone response failed")
		}
		panic(http.ErrAbortHandler)
	}
}
