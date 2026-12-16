package cache

import "time"

const maxSeen = 1_000_000

type use struct {
	first time.Time
	count int
}

func (c *Cache) trackUseLocked(key string) int {
	now := time.Now()
	window := time.Duration(c.cfg.AdmissionWindow) * time.Second

	u, ok := c.seen[key]
	if !ok || now.Sub(u.first) > window {
		if len(c.seen) >= maxSeen {
			c.pruneSeenLocked(now, window)
		}
		u = &use{first: now}
		c.seen[key] = u
	}
	u.count++
	return u.count
}

func (c *Cache) usesLocked(key string) int {
	if u, ok := c.seen[key]; ok {
		return u.count
	}
	return 0
}

func (c *Cache) pruneSeenLocked(now time.Time, window time.Duration) {
	for key, u := range c.seen {
		if now.Sub(u.first) > window {
			delete(c.seen, key)
		}
	}
	if len(c.seen) >= maxSeen {
		c.seen = map[string]*use{}
	}
}
