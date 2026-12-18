package cache

import (
	"cdn/pkg/store"
	"net/url"
	"strings"
	"time"

	log "github.com/sirupsen/logrus"
)

func (c *Cache) Purge(site *store.Site, p store.Purge) {
	bases := map[string]bool{}
	for _, raw := range p.Urls {
		u, err := url.Parse(raw)
		host := ""
		if err == nil {
			host = store.NormaliseHost(u.Host)
		}
		if err != nil || !store.HostMatches(p.Domain, host) {
			log.WithFields(log.Fields{"domain": p.Domain, "url": raw}).Error("Invalid purge URL")
			continue
		}
		if !strings.HasPrefix(u.Path, "/") {
			u.Path = "/" + u.Path
		}
		bases[buildKey(site.Config.Cache.Generation, host, u)] = true
	}

	keys := c.purgeFills(bases, p.At)

	c.mu.Lock()
	var files []string
	objects := 0
	for base := range bases {
		n, purged, variantKeys := c.purgeLocked(base, p.At, p.Soft)
		objects += n
		files = append(files, purged...)
		keys = append(keys, variantKeys...)
	}
	c.updateGaugesLocked()
	c.mu.Unlock()

	removeFiles(files...)
	c.clearPass(keys)

	metricCachePurged.Add(float64(objects))
	log.WithFields(log.Fields{
		"domain":  p.Domain,
		"urls":    len(p.Urls),
		"objects": objects,
		"soft":    p.Soft,
	}).Info("Purge applied")
}

func (c *Cache) purgeFills(bases map[string]bool, at time.Time) []string {
	c.fillMu.Lock()
	defer c.fillMu.Unlock()

	var keys []string
	for fillKey, f := range c.fills {
		if !bases[f.base] || !f.started.Before(at) {
			continue
		}
		f.purged.Store(true)
		delete(c.fills, fillKey)
		keys = append(keys, f.key)
	}
	for base := range bases {
		keys = append(keys, base)
	}
	return keys
}

func (c *Cache) purgeLocked(base string, at time.Time, soft bool) (int, []string, []string) {
	e, ok := c.entries[base]
	if !ok {
		return 0, nil, nil
	}

	targets := []*entry{e}
	if e.variants != nil {
		targets = targets[:0]
		for _, v := range e.variants {
			targets = append(targets, v)
		}
	}

	objects := 0
	var files, keys []string
	now := time.Now()
	for _, t := range targets {
		keys = append(keys, t.key)
		if !t.storedAt.Before(at) {
			continue
		}
		objects++
		if soft {
			if t.expires.After(now) {
				t.expires = now
			}
			continue
		}
		files = append(files, c.removeLocked(t)...)
	}
	return objects, files, keys
}

func (c *Cache) clearPass(keys []string) {
	c.fillMu.Lock()
	defer c.fillMu.Unlock()

	for _, key := range keys {
		delete(c.pass, key)
	}
}

// Wipe removes everything cached so far and stops in-progress fills from being stored.
func (c *Cache) Wipe() {
	before := time.Now()

	c.fillMu.Lock()
	for fillKey, f := range c.fills {
		if f.started.Before(before) {
			f.purged.Store(true)
			delete(c.fills, fillKey)
		}
	}
	clear(c.pass)
	c.fillMu.Unlock()

	c.mu.Lock()
	var stale []*entry
	for _, e := range c.entries {
		if e.variants == nil && e.storedAt.Before(before) {
			stale = append(stale, e)
		}
	}
	var files []string
	for _, e := range stale {
		if c.entries[e.key] == e {
			files = append(files, c.removeLocked(e)...)
		}
	}
	c.updateGaugesLocked()
	c.mu.Unlock()

	removeFiles(files...)
	metricCachePurged.Add(float64(len(stale)))
	log.WithFields(log.Fields{"objects": len(stale)}).Info("Cache wiped")
}
