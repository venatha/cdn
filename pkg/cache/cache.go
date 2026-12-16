package cache

import (
	"cdn/pkg/config"
	"container/list"
	"net/http"
	"os"
	"strconv"
	"sync"
	"time"

	log "github.com/sirupsen/logrus"
)

const memoryObjectMax = 1 << 20

type entry struct {
	key      string
	domain   string
	maxBytes int64
	status   int
	size     int64
	storedAt time.Time
	expires  time.Time

	header http.Header
	body   []byte
	file   string

	promoting  bool
	memElem    *list.Element
	diskElem   *list.Element
	domainElem *list.Element
}

func (e *entry) inMemory() bool {
	return e.memElem != nil
}

func (e *entry) onDisk() bool {
	return e.diskElem != nil
}

type domainUsage struct {
	bytes int64
	lru   *list.List
}

type Object struct {
	Status   int
	Header   http.Header
	StoredAt time.Time
	Body     []byte
	File     *os.File
	Offset   int64
	Size     int64
}

func (o *Object) Close() {
	if o.File != nil {
		o.File.Close()
	}
}

type Cache struct {
	cfg config.Cache

	mu        sync.Mutex
	entries   map[string]*entry
	memLRU    *list.List
	diskLRU   *list.List
	domains   map[string]*domainUsage
	memBytes  int64
	diskBytes int64
	seen      map[string]*use

	fillMu sync.Mutex
	fills  map[string]*fill
	pass   map[string]time.Time
}

func New(cfg config.Cache) (*Cache, error) {
	c := &Cache{
		cfg:     cfg,
		entries: map[string]*entry{},
		memLRU:  list.New(),
		diskLRU: list.New(),
		domains: map[string]*domainUsage{},
		seen:    map[string]*use{},
		fills:   map[string]*fill{},
		pass:    map[string]time.Time{},
	}
	if err := c.scan(); err != nil {
		return nil, err
	}
	return c, nil
}

func (c *Cache) Get(key string) (*Object, bool) {
	c.mu.Lock()

	e, ok := c.entries[key]
	if !ok {
		c.trackUseLocked(key)
		c.mu.Unlock()
		return nil, false
	}

	if time.Now().After(e.expires) {
		if e.inMemory() {
			metricCacheEvictions.WithLabelValues("memory", "expired").Inc()
		}
		if e.onDisk() {
			metricCacheEvictions.WithLabelValues("disk", "expired").Inc()
		}
		path := c.removeLocked(e)
		c.trackUseLocked(key)
		c.updateGaugesLocked()
		c.mu.Unlock()
		removeFiles(path)
		return nil, false
	}

	if e.onDisk() {
		c.diskLRU.MoveToFront(e.diskElem)
		c.domains[e.domain].lru.MoveToFront(e.domainElem)
	}

	if e.inMemory() {
		c.memLRU.MoveToFront(e.memElem)
		obj := &Object{Status: e.status, Header: e.header, StoredAt: e.storedAt, Body: e.body, Size: e.size}

		promote := !e.onDisk() && !e.promoting && c.trackUseLocked(key) >= c.cfg.DiskMinUses
		if promote {
			e.promoting = true
		}
		header, body := e.header, e.body
		c.mu.Unlock()

		if promote {
			go c.promote(e, header, body)
		}
		return obj, true
	}

	path := c.objectPath(e.file)
	c.mu.Unlock()

	obj, err := openObject(path)
	if err != nil {
		log.WithFields(log.Fields{"key": key, "path": path}).WithError(err).Error("Failed to read cached object")
		metricCacheDiskErrors.Inc()
		c.remove(e)
		return nil, false
	}
	return obj, true
}

func (c *Cache) promote(e *entry, header http.Header, body []byte) {
	name := fileName(e.key, e.storedAt)
	err := c.writeFile(name, metaFor(e, header), body)

	c.mu.Lock()
	e.promoting = false
	if err != nil {
		c.mu.Unlock()
		log.WithFields(log.Fields{"key": e.key}).WithError(err).Error("Failed to write cached object to disk")
		metricCacheDiskErrors.Inc()
		return
	}
	if c.entries[e.key] != e || e.onDisk() {
		c.mu.Unlock()
		removeFiles(c.objectPath(name))
		return
	}

	e.file = name
	c.addDiskLocked(e)
	files := c.enforceDiskLocked(e.domain, e.maxBytes)
	c.updateGaugesLocked()
	c.mu.Unlock()

	metricCacheAdmissions.WithLabelValues("disk").Inc()
	removeFiles(files...)
}

func (c *Cache) insert(e *entry) []string {
	c.mu.Lock()
	defer c.mu.Unlock()

	var files []string
	if old, ok := c.entries[e.key]; ok {
		files = append(files, c.removeLocked(old))
	}

	c.entries[e.key] = e
	if e.body != nil {
		e.memElem = c.memLRU.PushFront(e)
		c.memBytes += e.size
	}
	if e.file != "" {
		c.addDiskLocked(e)
		files = append(files, c.enforceDiskLocked(e.domain, e.maxBytes)...)
	}
	c.enforceMemoryLocked()
	c.updateGaugesLocked()
	return files
}

func (c *Cache) remove(e *entry) {
	c.mu.Lock()
	var path string
	if c.entries[e.key] == e {
		path = c.removeLocked(e)
		c.updateGaugesLocked()
	}
	c.mu.Unlock()
	removeFiles(path)
}

func (c *Cache) removeLocked(e *entry) string {
	c.dropMemoryLocked(e)
	path := c.dropDiskLocked(e)
	delete(c.entries, e.key)
	return path
}

func (c *Cache) addDiskLocked(e *entry) {
	du, ok := c.domains[e.domain]
	if !ok {
		du = &domainUsage{lru: list.New()}
		c.domains[e.domain] = du
	}

	e.diskElem = c.diskLRU.PushFront(e)
	e.domainElem = du.lru.PushFront(e)
	du.bytes += e.size
	c.diskBytes += e.size
	delete(c.seen, e.key)

	metricCacheDomainBytes.WithLabelValues(e.domain).Set(float64(du.bytes))
}

func (c *Cache) dropMemoryLocked(e *entry) {
	if !e.inMemory() {
		return
	}
	c.memLRU.Remove(e.memElem)
	e.memElem = nil
	c.memBytes -= e.size
	e.header, e.body = nil, nil
}

func (c *Cache) dropDiskLocked(e *entry) string {
	if !e.onDisk() {
		return ""
	}
	du := c.domains[e.domain]
	c.diskLRU.Remove(e.diskElem)
	du.lru.Remove(e.domainElem)
	e.diskElem, e.domainElem = nil, nil
	du.bytes -= e.size
	c.diskBytes -= e.size

	metricCacheDomainBytes.WithLabelValues(e.domain).Set(float64(du.bytes))
	return c.objectPath(e.file)
}

func (c *Cache) enforceMemoryLocked() {
	for c.memBytes > c.cfg.MemoryBytes {
		back := c.memLRU.Back()
		if back == nil {
			return
		}
		e := back.Value.(*entry)
		c.dropMemoryLocked(e)
		metricCacheEvictions.WithLabelValues("memory", "capacity").Inc()
		if !e.onDisk() {
			delete(c.entries, e.key)
		}
	}
}

func (c *Cache) enforceDiskLocked(domain string, maxBytes int64) []string {
	var files []string

	if du, ok := c.domains[domain]; ok && maxBytes > 0 {
		for du.bytes > maxBytes {
			back := du.lru.Back()
			if back == nil {
				break
			}
			files = append(files, c.evictDiskLocked(back.Value.(*entry), "quota"))
		}
	}

	for c.diskBytes > c.cfg.DiskBytes {
		back := c.diskLRU.Back()
		if back == nil {
			break
		}
		files = append(files, c.evictDiskLocked(back.Value.(*entry), "capacity"))
	}
	return files
}

func (c *Cache) evictDiskLocked(e *entry, reason string) string {
	path := c.dropDiskLocked(e)
	metricCacheEvictions.WithLabelValues("disk", reason).Inc()
	if !e.inMemory() {
		delete(c.entries, e.key)
	}
	return path
}

func (c *Cache) updateGaugesLocked() {
	metricCacheBytes.WithLabelValues("memory").Set(float64(c.memBytes))
	metricCacheBytes.WithLabelValues("disk").Set(float64(c.diskBytes))
	metricCacheObjects.WithLabelValues("memory").Set(float64(c.memLRU.Len()))
	metricCacheObjects.WithLabelValues("disk").Set(float64(c.diskLRU.Len()))
}

func fileName(key string, storedAt time.Time) string {
	return key + "-" + strconv.FormatInt(storedAt.UnixNano(), 16)
}

func removeFiles(paths ...string) {
	for _, path := range paths {
		if path == "" {
			continue
		}
		if err := os.Remove(path); err != nil && !os.IsNotExist(err) {
			log.WithFields(log.Fields{"path": path}).WithError(err).Error("Failed to remove cached object")
		}
	}
}
