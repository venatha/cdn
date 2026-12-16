package cache

import (
	"container/list"
	"net/http"
	"sync"
	"time"

	log "github.com/sirupsen/logrus"
)

type CacheEntry struct {
	Key    string
	Status int
	Header http.Header
	Body   []byte
	Expiry time.Time
	node   *list.Element
}

type LRUCache struct {
	mu       sync.Mutex
	capacity int
	items    map[string]*CacheEntry
	order    *list.List
}

func NewLRU(cap int) *LRUCache {
	return &LRUCache{
		capacity: cap,
		items:    map[string]*CacheEntry{},
		order:    list.New(),
	}
}

func (c *LRUCache) Get(key string) (*CacheEntry, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()

	e, ok := c.items[key]
	if !ok {
		return nil, false
	}

	if time.Now().After(e.Expiry) {
		c.remove(e)
		return nil, false
	}

	c.order.MoveToFront(e.node)
	return e, true
}

func (c *LRUCache) Set(key string, status int, header http.Header, body []byte, ttl time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if e, ok := c.items[key]; ok {
		c.remove(e)
	}

	e := &CacheEntry{
		Key:    key,
		Status: status,
		Header: header,
		Body:   body,
		Expiry: time.Now().Add(ttl),
	}

	node := c.order.PushFront(e)
	e.node = node
	c.items[key] = e

	if c.order.Len() > c.capacity {
		c.evict()
	}
	log.Println("[SET]", key)
}

func (c *LRUCache) evict() {
	back := c.order.Back()
	if back == nil {
		return
	}
	c.remove(back.Value.(*CacheEntry))
}

func (c *LRUCache) remove(e *CacheEntry) {
	c.order.Remove(e.node)
	delete(c.items, e.Key)
}
