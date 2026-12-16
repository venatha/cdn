package filters

import (
	"cdn/pkg/cache"
	"crypto/sha256"
	"encoding/hex"
	"log"
	"net/http"
	"strings"
	"time"
)

type CacheFilter struct {
	TTL              time.Duration
	cache            *cache.HybridCache
	enableExtensions []string
}

func (cf *CacheFilter) HandleRequest(c *Context, next HandlerFunc) {
	key := cf.buildCacheKey(c)
	c.Set("cache_key", key)

	if status, header, body, ok := cf.cache.Get(key); ok {
		log.Println("[HIT] ", key)
		c.Set("cache_hit", true)

		c.Response = &Response{
			StatusCode: status,
			Header:     header,
			Body:       body,
		}
		next(c)
		return
	}
	log.Println("[MISS] ", key)
	next(c)
}

func (cf *CacheFilter) HandleResponse(c *Context, next HandlerFunc) {
	if c.Response == nil || c.Response.StatusCode != 200 {
		next(c)
		return
	}

	k, ok := c.Get("cache_key")
	if !ok {
		next(c)
		return
	}

	_, _ = parseCacheControl(c.Response.Header)
	
	var shouldCache = false
	for ce := 0; ce < len(cf.enableExtensions); ce++ {
		if strings.HasSuffix(c.Request.URL.Path, cf.enableExtensions[ce]) {
			shouldCache = true
			break
		}
	}
	if !shouldCache {
		next(c)
		return
	}

	cf.cache.Set(
		k.(string),
		c.Response.StatusCode,
		c.Response.Header,
		c.Response.Body,
		cf.TTL,
	)

	next(c)
}

func (cf *CacheFilter) buildCacheKey(c *Context) string {
	u := c.Request.URL
	key := c.Request.Host + u.Path

	q := u.Query()
	var parts []string
	for k, v := range q {
		parts = append(parts, k+"="+strings.Join(v, ","))
	}
	key += "?" + strings.Join(parts, "&")
	hashSum := sha256.Sum256([]byte(key))
	hash := hex.EncodeToString(hashSum[:])
	return hash
}

func parseCacheControl(h http.Header) (time.Duration, bool) {
	/*cc := h.Get("Cache-Control")
	if cc == "" {
		return 0, false
	}

	parts := strings.Fields(cc)
	fmt.Println("[CC]", parts)

	var maxAge time.Duration
	var hasMaxAge bool

	for _, p := range parts {
		p = strings.TrimSpace(p)
		if p == "no-cache" || p == "no-store" || p == "private" {
			return 0, false
		}
		if strings.HasPrefix(p, "max-age=") {
			v := strings.TrimPrefix(p, "max-age=")
			sec, err := strconv.Atoi(v)
			if err == nil && sec > 0 {
				maxAge = time.Duration(sec) * time.Second
				hasMaxAge = true
			}
		}
	}
	if hasMaxAge {
		return maxAge, true
	}
	*/
	return 0, false
}

var globalCache *cache.HybridCache

func InitCache(redisAddr string) {
	globalCache = cache.NewHybridCache(1000, redisAddr)
}

func init() {
	Register("cache", func(cfg map[string]any) (any, error) {
		if globalCache == nil {
			InitCache("localhost:6379")
		}

		var extensions []string
		if exts, ok := cfg["enabled_extensions"].([]interface{}); ok {
			for _, ext := range exts {
				if s, ok := ext.(string); ok {
					extensions = append(extensions, s)
				}
			}
		}

		return &CacheFilter{
			TTL:              30 * time.Second,
			cache:            globalCache,
			enableExtensions: extensions,
		}, nil
	})
}
