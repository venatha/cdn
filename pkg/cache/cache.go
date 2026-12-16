package cache

import (
	"cdn/pkg/config"
	"container/list"
	"net/http"
	"os"
	"slices"
	"strconv"
	"sync"
	"time"

	log "github.com/sirupsen/logrus"
)

const memoryObjectMax = 1 << 20

type entry struct {
	key      string
	baseKey  string
	domain   string
	maxBytes int64
	status   int
	size     int64
	storedAt time.Time
	expires  time.Time

	etag           string
	lastModified   string
	swr            time.Duration
	sie            time.Duration
	mustRevalidate bool
	vary           []string
	variants       map[string]*entry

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
	Status         int
	Header         http.Header
	StoredAt       time.Time
	Expires        time.Time
	ETag           string
	LastModified   string
	Swr            time.Duration
	Sie            time.Duration
	MustRevalidate bool

	Body   []byte
	File   *os.File
	Offset int64
	Size   int64
}

func (o *Object) Close() {
	if o.File != nil {
		o.File.Close()
		o.File = nil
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

func (c *Cache) Lookup(base string, r *http.Request) (*Object, string) {
	c.mu.Lock()

	key := base
	e, ok := c.entries[base]
	if ok && e.variants != nil {
		key = variantKey(base, e.vary, r.Header)
		e, ok = c.entries[key]
	}
	if !ok {
		c.trackUseLocked(base)
		c.mu.Unlock()
		return nil, key
	}

	if e.onDisk() {
		c.diskLRU.MoveToFront(e.diskElem)
		c.domains[e.domain].lru.MoveToFront(e.domainElem)
	}
	obj := objectFor(e)

	if e.inMemory() {
		c.memLRU.MoveToFront(e.memElem)
		obj.Header, obj.Body = e.header, e.body

		promote := !e.onDisk() && !e.promoting && c.trackUseLocked(base) >= c.cfg.DiskMinUses
		var meta fileMeta
		if promote {
			e.promoting = true
			meta = metaFor(e, e.header)
		}
		c.mu.Unlock()

		if promote {
			go c.promote(e, meta, obj.Body)
		}
		return obj, key
	}

	path := c.objectPath(e.file)
	c.mu.Unlock()

	file, err := openObject(path)
	if err != nil {
		log.WithFields(log.Fields{"key": key, "path": path}).WithError(err).Error("Failed to read cached object")
		metricCacheDiskErrors.Inc()
		c.remove(e)
		return nil, key
	}
	obj.Header, obj.File, obj.Offset, obj.Size = file.Header, file.File, file.Offset, file.Size
	return obj, key
}

func objectFor(e *entry) *Object {
	return &Object{
		Status:         e.status,
		StoredAt:       e.storedAt,
		Expires:        e.expires,
		ETag:           e.etag,
		LastModified:   e.lastModified,
		Swr:            e.swr,
		Sie:            e.sie,
		MustRevalidate: e.mustRevalidate,
		Size:           e.size,
	}
}

func (c *Cache) promote(e *entry, meta fileMeta, body []byte) {
	name := fileName(e.key, meta.StoredAt)
	err := c.writeFile(name, meta, body)

	c.mu.Lock()
	e.promoting = false
	if err != nil {
		c.mu.Unlock()
		logDiskError(e.key, err)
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

func (c *Cache) refresh(key string, header http.Header, p policy, now time.Time) {
	if !p.cacheable {
		c.removeKey(key)
		return
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	e, ok := c.entries[key]
	if !ok || e.variants != nil {
		return
	}
	e.storedAt = now
	e.expires = now.Add(p.ttl)
	e.etag, e.lastModified = header.Get("ETag"), header.Get("Last-Modified")
	e.swr, e.sie, e.mustRevalidate = p.swr, p.sie, p.mustRevalidate
	if e.inMemory() {
		e.header = header
	}
}

func (c *Cache) removeKey(key string) {
	c.mu.Lock()
	e, ok := c.entries[key]
	if !ok || e.variants != nil {
		c.mu.Unlock()
		return
	}
	files := c.removeLocked(e)
	c.updateGaugesLocked()
	c.mu.Unlock()
	removeFiles(files...)
}

func (c *Cache) insert(e *entry) []string {
	c.mu.Lock()
	defer c.mu.Unlock()

	files := c.insertLocked(e)
	c.updateGaugesLocked()
	return files
}

func (c *Cache) insertLocked(e *entry) []string {
	var files []string
	if old, ok := c.entries[e.key]; ok {
		files = append(files, c.removeLocked(old)...)
	}

	if e.key != e.baseKey {
		marker, ok := c.entries[e.baseKey]
		if ok && (marker.variants == nil || !slices.Equal(marker.vary, e.vary)) {
			files = append(files, c.removeLocked(marker)...)
			ok = false
		}
		if !ok {
			marker = &entry{key: e.baseKey, baseKey: e.baseKey, vary: e.vary, variants: map[string]*entry{}}
			c.entries[e.baseKey] = marker
		}
		marker.variants[e.key] = e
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
	return files
}

func (c *Cache) remove(e *entry) {
	c.mu.Lock()
	var files []string
	if c.entries[e.key] == e {
		files = c.removeLocked(e)
		c.updateGaugesLocked()
	}
	c.mu.Unlock()
	removeFiles(files...)
}

func (c *Cache) removeLocked(e *entry) []string {
	var files []string
	for _, v := range e.variants {
		files = append(files, c.removeLocked(v)...)
	}

	c.dropMemoryLocked(e)
	if path := c.dropDiskLocked(e); path != "" {
		files = append(files, path)
	}
	c.forgetLocked(e)
	return files
}

func (c *Cache) forgetLocked(e *entry) {
	if c.entries[e.key] == e {
		delete(c.entries, e.key)
	}
	if e.key == e.baseKey {
		return
	}

	marker, ok := c.entries[e.baseKey]
	if ok && marker.variants[e.key] == e {
		delete(marker.variants, e.key)
		if len(marker.variants) == 0 {
			delete(c.entries, marker.key)
		}
	}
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
	delete(c.seen, e.baseKey)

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
			c.forgetLocked(e)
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
		c.forgetLocked(e)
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
