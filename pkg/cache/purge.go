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
	for _, path := range p.Paths {
		u, err := url.Parse(path)
		if err != nil || u.Host != "" || !strings.HasPrefix(u.Path, "/") {
			log.WithFields(log.Fields{"domain": p.Domain, "path": path}).Error("Invalid purge path")
			continue
		}
		bases[buildKey(site.Config.Cache.Generation, p.Domain, u)] = true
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
		"paths":   len(p.Paths),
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
