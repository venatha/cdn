package cache

import (
	"cdn/pkg/config"
	"container/list"
	"net/http"
	"os"
	"path/filepath"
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
	length   int64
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
	disk   *disk
	file   string

	promoting  bool
	hot        bool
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

	// Length is the full object length when the object is stored in chunks; Size is then the length of chunk 0.
	Length int64
}

func (o *Object) Close() {
	if o.File != nil {
		o.File.Close()
		o.File = nil
	}
}

type Cache struct {
	cfg config.Cache

	mu       sync.Mutex
	entries  map[string]*entry
	memLRU   *list.List
	disks    []*disk
	domains  map[string]*domainUsage
	memBytes int64
	seen     map[string]*use

	fillMu sync.Mutex
	fills  map[string]*fill
	pass   map[string]time.Time

	hot hotKeys
}

func New(cfg config.Cache) *Cache {
	c := &Cache{
		cfg:     cfg,
		entries: map[string]*entry{},
		memLRU:  list.New(),
		domains: map[string]*domainUsage{},
		seen:    map[string]*use{},
		fills:   map[string]*fill{},
		pass:    map[string]time.Time{},
		hot:     hotKeys{uses: map[string]*use{}},
	}
	for _, path := range cfg.Disks {
		c.disks = append(c.disks, &disk{path: filepath.Clean(path), lru: list.New()})
	}
	if len(c.disks) == 0 {
		log.Warn("No cache disks configured, caching in memory only")
		return c
	}

	c.scan()
	go c.watchDisks()
	return c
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
		e.disk.lru.MoveToFront(e.diskElem)
		c.domains[e.domain].lru.MoveToFront(e.domainElem)
	}
	obj := objectFor(e)

	if e.inMemory() {
		c.memLRU.MoveToFront(e.memElem)
		obj.Header, obj.Body = e.header, e.body

		var d *disk
		if !e.onDisk() && !e.promoting && !e.hot && c.trackUseLocked(base) >= c.cfg.DiskMinUses {
			d = c.pickDiskLocked(e.baseKey)
		}
		var meta fileMeta
		if d != nil {
			e.promoting = true
			meta = metaFor(e, e.header)
		}
		c.mu.Unlock()

		if d != nil {
			go c.promote(e, d, meta, obj.Body)
		}
		return obj, key
	}

	d, path := e.disk, e.disk.objectPath(e.file)
	c.mu.Unlock()

	file, err := openObject(path)
	if err != nil {
		c.diskError(d, key, err)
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
		Length:         e.length,
	}
}

func (c *Cache) promote(e *entry, d *disk, meta fileMeta, body []byte) {
	name := fileName(e.key, meta.StoredAt)
	err := writeFile(d, name, meta, body)

	c.mu.Lock()
	e.promoting = false
	if err != nil {
		c.mu.Unlock()
		c.diskError(d, e.key, err)
		return
	}
	if c.entries[e.key] != e || e.onDisk() || d.failed {
		c.mu.Unlock()
		removeFiles(d.objectPath(name))
		return
	}

	e.disk, e.file = d, name
	c.addDiskLocked(e)
	files := c.enforceDiskLocked(e)
	c.updateGaugesLocked()
	c.mu.Unlock()

	metricCacheAdmissions.WithLabelValues("disk").Inc()
	removeFiles(files...)
}

func (c *Cache) refresh(f *fill, header http.Header, p policy) {
	if !p.cacheable {
		c.removeKey(f.key)
		return
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	e, ok := c.entries[f.key]
	if !ok || e.variants != nil || f.purged.Load() {
		return
	}
	e.storedAt = f.started
	e.expires = f.started.Add(p.ttl)
	e.etag, e.lastModified = header.Get("ETag"), header.Get("Last-Modified")
	e.swr, e.sie, e.mustRevalidate = p.swr, p.sie, p.mustRevalidate
	e.hot = false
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

func (c *Cache) insertLocked(e *entry) []string {
	if e.file != "" && e.disk.failed {
		e.disk, e.file = nil, ""
		if e.body == nil {
			return nil
		}
	}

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
		files = append(files, c.enforceDiskLocked(e)...)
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

	e.diskElem = e.disk.lru.PushFront(e)
	e.domainElem = du.lru.PushFront(e)
	du.bytes += e.size
	e.disk.bytes += e.size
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
	e.disk.lru.Remove(e.diskElem)
	du.lru.Remove(e.domainElem)
	e.diskElem, e.domainElem = nil, nil
	du.bytes -= e.size
	e.disk.bytes -= e.size

	metricCacheDomainBytes.WithLabelValues(e.domain).Set(float64(du.bytes))
	return e.disk.objectPath(e.file)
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

func (c *Cache) enforceDiskLocked(e *entry) []string {
	var files []string

	if du, ok := c.domains[e.domain]; ok && e.maxBytes > 0 {
		for du.bytes > e.maxBytes {
			back := du.lru.Back()
			if back == nil {
				break
			}
			files = append(files, c.evictDiskLocked(back.Value.(*entry), "quota"))
		}
	}

	return append(files, c.shrinkDiskLocked(e.disk, e.disk.capacity, "capacity")...)
}

func (c *Cache) shrinkDiskLocked(d *disk, limit int64, reason string) []string {
	var files []string
	for d.bytes > limit {
		back := d.lru.Back()
		if back == nil {
			break
		}
		files = append(files, c.evictDiskLocked(back.Value.(*entry), reason))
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
	var bytes int64
	objects := 0
	for _, d := range c.disks {
		bytes += d.bytes
		objects += d.lru.Len()

		up := 1.0
		if d.failed {
			up = 0
		}
		metricCacheDiskUp.WithLabelValues(d.path).Set(up)
		metricCacheDiskBytes.WithLabelValues(d.path).Set(float64(d.bytes))
		metricCacheDiskCapacity.WithLabelValues(d.path).Set(float64(d.capacity))
	}

	metricCacheBytes.WithLabelValues("memory").Set(float64(c.memBytes))
	metricCacheBytes.WithLabelValues("disk").Set(float64(bytes))
	metricCacheObjects.WithLabelValues("memory").Set(float64(c.memLRU.Len()))
	metricCacheObjects.WithLabelValues("disk").Set(float64(objects))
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
