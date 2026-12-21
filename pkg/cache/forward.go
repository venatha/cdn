package cache

import (
	"bytes"
	"cdn/pkg/filters"
	"cdn/pkg/peer"
	"cdn/pkg/store"
	"context"
	"errors"
	"io"
	"net/http"
	"strconv"
	"time"

	log "github.com/sirupsen/logrus"
)

// forwardTo serves the request from the owner of base and returns false when this node should serve it itself.
// With keep set, a complete response is also kept here as a hot copy.
func (s *Stage) forwardTo(c *filters.Context, site *store.Site, base string, keep bool) bool {
	r := c.Request
	resp, err := s.peers.Fetch(r, base, nil)
	if err != nil {
		return true
	}
	if resp == nil {
		return false
	}
	defer resp.Body.Close()

	c.CacheStatus = resp.Header.Get(peer.HeaderCache)
	ttl, ttlErr := strconv.ParseInt(resp.Header.Get(peer.HeaderTtl), 10, 64)
	keep = keep && ttlErr == nil && ttl > 0 && resp.StatusCode == http.StatusOK && resp.ContentLength >= 0 && resp.ContentLength <= chunkSize
	length, chunked := strconv.ParseInt(resp.Header.Get(peer.HeaderLength), 10, 64)

	m := manifest{base: base, key: resp.Header.Get(peer.HeaderObject), validator: resp.Header.Get(peer.HeaderValidator), length: length, storedAt: time.Now()}
	for _, h := range []string{peer.HeaderCache, peer.HeaderTtl, peer.HeaderLength, peer.HeaderObject, peer.HeaderValidator} {
		resp.Header.Del(h)
	}
	header := resp.Header.Clone()

	if chunked == nil {
		header.Set("Content-Length", strconv.FormatInt(length, 10))
		m.header = header
		var first io.ReadCloser = resp.Body
		if keep {
			first = keepReader(resp.Body, resp.ContentLength, func(body []byte) {
				s.cache.keepHot(base, site.Config.Domain, r, header, body, time.Duration(ttl)*time.Second, length)
			})
		}
		s.serveChunked(c, site, m, first)
		return true
	}

	h := c.Writer.Header()
	for k, v := range resp.Header {
		h[k] = v
	}
	c.Writer.WriteHeader(resp.StatusCode)

	var buf *bytes.Buffer
	var w io.Writer = c.Writer
	if keep {
		buf = bytes.NewBuffer(make([]byte, 0, resp.ContentLength))
		w = io.MultiWriter(c.Writer, buf)
	}
	if _, err := io.Copy(w, resp.Body); err != nil {
		if !errors.Is(err, context.Canceled) && r.Context().Err() == nil {
			log.WithFields(log.Fields{"request_id": c.RequestId}).WithError(err).Error("Peer response failed")
		}
		panic(http.ErrAbortHandler)
	}

	if buf != nil && int64(buf.Len()) == resp.ContentLength {
		s.cache.keepHot(base, site.Config.Domain, r, header, buf.Bytes(), time.Duration(ttl)*time.Second, 0)
	}
	return true
}
