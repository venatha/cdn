package cache

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"time"

	"github.com/redis/go-redis/v9"
	log "github.com/sirupsen/logrus"
)

type CachedResponse struct {
	Status int         `json:"status"`
	Header http.Header `json:"header"`
	Body   []byte      `json:"body"`
}

type HybridCache struct {
	l1    *LRUCache
	redis *redis.Client
}

func NewHybridCache(l1Size int, redisAddr string) *HybridCache {
	rdb := redis.NewClient(&redis.Options{
		Addr: redisAddr,
	})

	// Test connection
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := rdb.Ping(ctx).Err(); err != nil {
		log.WithError(err).Info("Redis unavailable, using L1 only")
	} else {
		log.Info("Connected to Redis")
	}

	return &HybridCache{
		l1:    NewLRU(l1Size),
		redis: rdb,
	}
}

func (c *HybridCache) Get(key string) (int, http.Header, []byte, bool) {
	// Try L1 first
	if entry, ok := c.l1.Get(key); ok {
		return entry.Status, entry.Header, entry.Body, true
	}

	// Try L2 (Redis)
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()

	data, err := c.redis.Get(ctx, "cdn:"+key).Bytes()
	if err != nil {
		if !errors.Is(err, redis.Nil) {
			log.WithFields(log.Fields{"key": key}).WithError(err).Info("Redis get failed")
		}
		return 0, nil, nil, false
	}

	var resp CachedResponse
	if err := json.Unmarshal(data, &resp); err != nil {
		log.WithFields(log.Fields{"key": key}).WithError(err).Info("Failed to unmarshal cached response")
		return 0, nil, nil, false
	}

	log.WithFields(log.Fields{"key": key}).Info("Cache L2 hit")

	// Promote to L1
	ttl, err := c.redis.TTL(ctx, "cdn:"+key).Result()
	if err == nil && ttl > 0 {
		c.l1.Set(key, resp.Status, resp.Header, resp.Body, ttl)
	}

	return resp.Status, resp.Header, resp.Body, true
}

func (c *HybridCache) Set(key string, status int, header http.Header, body []byte, ttl time.Duration) {
	// Set in L1
	c.l1.Set(key, status, header, body, ttl)

	// Set in L2 (Redis)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
		defer cancel()

		resp := CachedResponse{
			Status: status,
			Header: header,
			Body:   body,
		}

		data, err := json.Marshal(resp)
		if err != nil {
			log.WithFields(log.Fields{"key": key}).WithError(err).Info("Failed to marshal cached response")
			return
		}

		if err := c.redis.Set(ctx, "cdn:"+key, data, ttl).Err(); err != nil {
			log.WithFields(log.Fields{"key": key}).WithError(err).Info("Redis set failed")
		}
	}()
}

func (c *HybridCache) Invalidate(key string) {
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	c.redis.Del(ctx, "cdn:"+key)
}
