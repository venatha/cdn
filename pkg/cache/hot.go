package cache

import (
	"net/http"
	"sync"
	"time"
)

const (
	hotRequests = 50
	hotWindow   = 10 * time.Second
	hotTTL      = 10 * time.Second
	maxHot      = 100_000
)

// hotKeys counts requests per key on the receiving node, so keys owned elsewhere that get very busy can be kept in RAM here too.
type hotKeys struct {
	mu   sync.Mutex
	uses map[string]*use
}

func (h *hotKeys) hit(key string) bool {
	now := time.Now()

	h.mu.Lock()
	defer h.mu.Unlock()

	u, ok := h.uses[key]
	if !ok || now.Sub(u.first) > hotWindow {
		if len(h.uses) >= maxHot {
			for k, old := range h.uses {
				if now.Sub(old.first) > hotWindow {
					delete(h.uses, k)
				}
			}
			if len(h.uses) >= maxHot {
				h.uses = map[string]*use{}
			}
		}
		u = &use{first: now}
		h.uses[key] = u
	}
	u.count++
	return u.count >= hotRequests
}

// keepHot stores a copy of a response served by the key's owner in RAM for at most hotTTL.
func (c *Cache) keepHot(base, domain string, r *http.Request, header http.Header, body []byte, ttl time.Duration, length int64) {
	vary, star := parseVary(header)
	if star || ttl <= 0 {
		return
	}
	key := base
	if len(vary) > 0 {
		key = variantKey(base, vary, r.Header)
	}

	now := time.Now()
	e := &entry{
		key:          key,
		baseKey:      base,
		domain:       domain,
		status:       http.StatusOK,
		size:         int64(len(body)),
		length:       length,
		storedAt:     now,
		expires:      now.Add(min(ttl, hotTTL)),
		etag:         header.Get("ETag"),
		lastModified: header.Get("Last-Modified"),
		vary:         vary,
		header:       header,
		body:         body,
		hot:          true,
	}

	c.mu.Lock()
	files := c.insertLocked(e)
	c.updateGaugesLocked()
	c.mu.Unlock()

	metricCacheHotCopies.Inc()
	removeFiles(files...)
}
