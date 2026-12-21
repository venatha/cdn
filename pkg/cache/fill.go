package cache

import (
	"cdn/pkg/store"
	"context"
	"errors"
	"io"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	log "github.com/sirupsen/logrus"
)

const (
	fillIdleTimeout = 60 * time.Second
	passTTL         = 60 * time.Second
	maxPass         = 100_000
)

var errFillFailed = errors.New("origin fill failed")

type fillState int

const (
	fillPending fillState = iota
	fillStreaming
	fillPass
	fillRevalidated
	fillChanged
)

type fill struct {
	c           *Cache
	fillKey     string
	base        string
	key         string
	domain      string
	cfg         store.CacheConfig
	req         *http.Request
	stale       *Object
	background  bool
	disk        *disk
	started     time.Time
	cancel      context.CancelFunc
	timer       *time.Timer
	proxyHeader http.Header
	purged      atomic.Bool

	// A chunk fill fetches bytes rangeStart to rangeEnd of a chunked object.
	chunk      bool
	rangeStart int64
	rangeEnd   int64

	mu     sync.Mutex
	cond   *sync.Cond
	state  fillState
	status int
	header http.Header
	length int64
	// total is set when the range probe found an object larger than one chunk.
	total int64
	// partial means the origin sent part of an object that can't be stored in chunks, so clients fetch it themselves.
	partial bool
	vary    []string
	entry   *entry
	pr      *io.PipeReader
	pw      *io.PipeWriter
	buf     []byte
	file    *os.File
	offset  int64
	size    int64
	done    bool
	failed  bool
	refs    int
}

func (c *Cache) newFill(fillKey, base, key string, site *store.Site, req *http.Request, stale *Object, background bool) *fill {
	f := &fill{
		c:           c,
		fillKey:     fillKey,
		base:        base,
		key:         key,
		domain:      site.Config.Domain,
		cfg:         site.Config.Cache,
		req:         req,
		stale:       stale,
		background:  background,
		disk:        c.diskFor(base),
		started:     time.Now(),
		proxyHeader: http.Header{},
		length:      -1,
		refs:        2,
	}
	f.cond = sync.NewCond(&f.mu)
	return f
}

func (c *Cache) joinFill(cand *fill) (*fill, bool) {
	c.fillMu.Lock()
	defer c.fillMu.Unlock()

	if f, ok := c.fills[cand.fillKey]; ok {
		f.mu.Lock()
		f.refs++
		f.mu.Unlock()
		metricCacheCollapsed.Inc()
		return f, false
	}

	c.fills[cand.fillKey] = cand
	return cand, true
}

func (c *Cache) endFill(f *fill) {
	c.fillMu.Lock()
	if c.fills[f.fillKey] == f {
		delete(c.fills, f.fillKey)
	}
	c.fillMu.Unlock()
}

func (c *Cache) isPass(key string) bool {
	c.fillMu.Lock()
	defer c.fillMu.Unlock()

	until, ok := c.pass[key]
	if ok && time.Now().After(until) {
		delete(c.pass, key)
		return false
	}
	return ok
}

func (c *Cache) markPass(key string) {
	c.fillMu.Lock()
	defer c.fillMu.Unlock()

	now := time.Now()
	if len(c.pass) >= maxPass {
		for k, until := range c.pass {
			if now.After(until) {
				delete(c.pass, k)
			}
		}
		if len(c.pass) >= maxPass {
			c.pass = map[string]time.Time{}
		}
	}
	c.pass[key] = now.Add(passTTL)
}

func (f *fill) Header() http.Header {
	return f.proxyHeader
}

func (f *fill) WriteHeader(status int) {
	if status >= 100 && status < 200 {
		return
	}

	f.mu.Lock()
	if f.state != fillPending {
		f.mu.Unlock()
		return
	}

	f.status = status
	f.header = f.proxyHeader.Clone()
	f.length = contentLength(f.header)
	f.vary, _ = parseVary(f.header)

	if f.chunk {
		if !f.chunkMatchesLocked() {
			f.state = fillChanged
			if status >= 500 {
				f.state = fillStreaming
			}
			f.cond.Broadcast()
			f.mu.Unlock()
			f.cancel()
			return
		}
		status = f.wholeLocked(f.rangeEnd - f.rangeStart + 1)
	} else if status == http.StatusPartialContent {
		status = f.probedLocked()
	}

	if status == http.StatusNotModified && f.stale != nil {
		f.header = mergeHeader(f.stale.Header, f.header)
		f.state = fillRevalidated
		header := f.header
		f.cond.Broadcast()
		f.mu.Unlock()

		f.c.refresh(f, header, evaluate(f.req, f.stale.Status, header, f.cfg))
		return
	}

	p := evaluate(f.req, status, f.header, f.cfg)
	inMemory := f.length >= 0 && f.length <= memoryObjectMax
	switch {
	case f.chunk:
		f.state = fillStreaming
		if p.cacheable {
			f.entry = f.newEntry(p)
		}
	case f.total > 0 && (!p.cacheable || validator(f.header) == "" || f.total > f.c.cfg.MaxObjectBytes):
		f.state, f.partial = fillPass, true
	case f.total > 0:
		f.state = fillStreaming
		f.entry = f.newEntry(p)
		f.entry.length = f.total
	case f.partial:
		f.state = fillPass
	case p.cacheable && f.length <= f.c.cfg.MaxObjectBytes && (f.disk != nil || inMemory):
		f.state = fillStreaming
		f.entry = f.newEntry(p)
	case status >= 500:
		f.state = fillStreaming
	default:
		f.state = fillPass
		if !f.background {
			f.pr, f.pw = io.Pipe()
		}
	}
	state, partial := f.state, f.partial
	f.cond.Broadcast()
	f.mu.Unlock()

	if state == fillPass {
		f.c.markPass(f.key)
		if f.stale != nil {
			f.c.removeKey(f.key)
		}
		if f.background || partial {
			f.cancel()
		}
	}
}

// probedLocked turns the response to the range probe into a whole object, or the first chunk of a larger one.
func (f *fill) probedLocked() int {
	start, end, total, ok := parseContentRange(f.header.Get("Content-Range"))
	if !ok || start != 0 {
		f.partial = true
		return f.status
	}
	if end+1 < total {
		f.total = total
	}
	status := f.wholeLocked(end + 1)
	f.header.Set("Content-Length", strconv.FormatInt(total, 10))
	return status
}

// wholeLocked treats a 206 as a 200 of length bytes.
func (f *fill) wholeLocked(length int64) int {
	f.status, f.length = http.StatusOK, length
	f.header.Del("Content-Range")
	f.header.Set("Content-Length", strconv.FormatInt(length, 10))
	return http.StatusOK
}

func (f *fill) chunkMatchesLocked() bool {
	if f.status != http.StatusPartialContent {
		return false
	}
	start, end, total, ok := parseContentRange(f.header.Get("Content-Range"))
	return ok && start == f.rangeStart && end == f.rangeEnd && total >= end+1
}

func parseContentRange(v string) (int64, int64, int64, bool) {
	spec, ok := strings.CutPrefix(v, "bytes ")
	if !ok {
		return 0, 0, 0, false
	}
	rng, size, ok := strings.Cut(spec, "/")
	if !ok {
		return 0, 0, 0, false
	}
	first, last, ok := strings.Cut(rng, "-")
	if !ok {
		return 0, 0, 0, false
	}
	start, err1 := strconv.ParseInt(first, 10, 64)
	end, err2 := strconv.ParseInt(last, 10, 64)
	total, err3 := strconv.ParseInt(size, 10, 64)
	if err1 != nil || err2 != nil || err3 != nil || start > end || end >= total {
		return 0, 0, 0, false
	}
	return start, end, total, true
}

func (f *fill) newEntry(p policy) *entry {
	key := f.base
	if len(p.vary) > 0 {
		key = variantKey(f.base, p.vary, f.req.Header)
	}

	return &entry{
		key:            key,
		baseKey:        f.base,
		domain:         f.domain,
		maxBytes:       f.cfg.MaxBytes,
		status:         f.status,
		storedAt:       f.started,
		expires:        f.started.Add(p.ttl),
		etag:           f.header.Get("ETag"),
		lastModified:   f.header.Get("Last-Modified"),
		swr:            p.swr,
		sie:            p.sie,
		mustRevalidate: p.mustRevalidate,
		vary:           p.vary,
	}
}

func (f *fill) Write(b []byte) (int, error) {
	f.mu.Lock()
	pending := f.state == fillPending
	f.mu.Unlock()
	if pending {
		f.WriteHeader(http.StatusOK)
	}

	f.timer.Reset(fillIdleTimeout)

	f.mu.Lock()
	if f.state == fillPass && f.pw != nil {
		pw := f.pw
		f.mu.Unlock()
		return pw.Write(b)
	}
	if f.state != fillStreaming || f.failed {
		f.mu.Unlock()
		return 0, errFillFailed
	}

	limit := int64(memoryObjectMax)
	if f.chunk || f.total > 0 {
		limit = chunkSize
	}
	if f.file == nil && f.size+int64(len(b)) <= limit {
		f.buf = append(f.buf, b...)
		f.size += int64(len(b))
		f.cond.Broadcast()
		f.mu.Unlock()
		return len(b), nil
	}

	if f.file == nil {
		if err := f.spillLocked(); err != nil {
			f.failed = true
			f.cond.Broadcast()
			f.mu.Unlock()
			f.diskError(err)
			return 0, errFillFailed
		}
	}
	file := f.file
	f.mu.Unlock()

	_, err := file.Write(b)

	f.mu.Lock()
	if err != nil {
		f.failed = true
	} else {
		f.size += int64(len(b))
		if f.size > f.c.cfg.MaxObjectBytes {
			f.entry = nil
		}
	}
	f.cond.Broadcast()
	f.mu.Unlock()

	if err != nil {
		f.diskError(err)
		return 0, errFillFailed
	}
	return len(b), nil
}

func (f *fill) diskError(err error) {
	if f.disk == nil {
		log.WithFields(log.Fields{"key": f.key}).WithError(err).Error("Fill needs a cache disk")
		return
	}
	f.c.diskError(f.disk, f.key, err)
}

func (f *fill) spillLocked() error {
	meta := fileMeta{Key: f.key, Status: f.status, Header: f.header}
	if f.entry != nil {
		meta = metaFor(f.entry, f.header)
	}

	if f.disk == nil {
		return errNoDisk
	}
	file, offset, err := createFile(f.disk, meta)
	if err != nil {
		return err
	}
	if _, err := file.Write(f.buf); err != nil {
		file.Close()
		removeFiles(file.Name())
		return err
	}

	f.file, f.offset, f.buf = file, offset, nil
	return nil
}

func (f *fill) finish(failed bool) {
	f.timer.Stop()

	f.mu.Lock()
	if f.state == fillPending {
		f.state, f.status, f.header = fillStreaming, http.StatusBadGateway, http.Header{}
	}
	f.failed = f.failed || failed
	f.done = true

	result := "not_stored"
	switch {
	case f.state == fillRevalidated:
		result = "revalidated"
	case f.state == fillPass:
		result = "pass"
	case f.state == fillChanged:
		result = "changed"
	case f.failed:
		result = "error"
	}
	store := f.state == fillStreaming && f.entry != nil && !f.failed
	pw := f.pw
	f.cond.Broadcast()
	f.mu.Unlock()

	if pw != nil {
		if f.failed {
			pw.CloseWithError(errFillFailed)
		} else {
			pw.Close()
		}
	}

	if store && f.c.storeFill(f) {
		result = "stored"
	} else if !store && f.file != nil {
		removeFiles(f.file.Name())
	}

	f.c.endFill(f)
	metricCacheFills.WithLabelValues(result).Inc()
	f.release()
}

func (f *fill) release() {
	f.mu.Lock()
	f.refs--
	file := f.file
	closeFile := f.refs == 0 && file != nil
	f.mu.Unlock()

	if closeFile {
		file.Close()
	}
}

func (f *fill) waitHeader() fillState {
	f.mu.Lock()
	defer f.mu.Unlock()
	for f.state == fillPending {
		f.cond.Wait()
	}
	return f.state
}

func (f *fill) isError() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.status >= 500
}

func (f *fill) sameVariant(h http.Header) bool {
	f.mu.Lock()
	vary := f.vary
	f.mu.Unlock()

	return len(vary) == 0 || variantKey(f.base, vary, h) == variantKey(f.base, vary, f.req.Header)
}

func (f *fill) totalSize() (int64, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for f.length < 0 && !f.done {
		f.cond.Wait()
	}
	if f.failed {
		return 0, errFillFailed
	}
	if f.length >= 0 {
		return f.length, nil
	}
	return f.size, nil
}

func (c *Cache) storeFill(f *fill) bool {
	if f.purged.Load() {
		if f.file != nil {
			removeFiles(f.file.Name())
		}
		return false
	}

	e := f.entry
	e.size = f.size

	c.mu.Lock()
	old, ok := c.entries[e.key]
	toDisk := c.usesLocked(f.base) >= c.cfg.DiskMinUses || (ok && old.onDisk())
	d := f.disk
	if f.file == nil {
		d = c.pickDiskLocked(f.base)
	}
	c.mu.Unlock()

	name := fileName(e.key, e.storedAt)
	if f.file == nil {
		if f.size <= memoryObjectMax {
			e.header, e.body = f.header, f.buf
		}
		if toDisk && d != nil {
			if err := writeFile(d, name, metaFor(e, f.header), f.buf); err != nil {
				c.diskError(d, e.key, err)
			} else {
				e.disk, e.file = d, name
			}
		}
		if e.body == nil && e.file == "" {
			return false
		}
	} else {
		if !toDisk {
			removeFiles(f.file.Name())
			return false
		}
		if err := moveFile(d, f.file.Name(), name); err != nil {
			c.diskError(d, e.key, err)
			removeFiles(f.file.Name())
			return false
		}
		e.disk, e.file = d, name
	}

	c.mu.Lock()
	if f.purged.Load() {
		c.mu.Unlock()
		if e.file != "" {
			removeFiles(d.objectPath(e.file))
		}
		return false
	}
	files := c.insertLocked(e)
	inMemory, onDisk := e.body != nil, e.file != ""
	c.updateGaugesLocked()
	c.mu.Unlock()

	if inMemory {
		metricCacheAdmissions.WithLabelValues("memory").Inc()
	}
	if onDisk {
		metricCacheAdmissions.WithLabelValues("disk").Inc()
	}
	removeFiles(files...)
	return true
}

type fillReader struct {
	f   *fill
	pos int64
}

func (r *fillReader) Read(p []byte) (int, error) {
	f := r.f

	f.mu.Lock()
	for r.pos >= f.size && !f.done && !f.failed {
		f.cond.Wait()
	}
	if f.failed {
		f.mu.Unlock()
		return 0, errFillFailed
	}
	if r.pos >= f.size {
		f.mu.Unlock()
		return 0, io.EOF
	}

	n := min(int64(len(p)), f.size-r.pos)
	if f.file == nil {
		copy(p, f.buf[r.pos:r.pos+n])
		f.mu.Unlock()
	} else {
		file, offset := f.file, f.offset
		f.mu.Unlock()
		if _, err := file.ReadAt(p[:n], offset+r.pos); err != nil {
			return 0, err
		}
	}

	r.pos += n
	return int(n), nil
}

func (r *fillReader) Seek(offset int64, whence int) (int64, error) {
	switch whence {
	case io.SeekStart:
		r.pos = offset
	case io.SeekCurrent:
		r.pos += offset
	case io.SeekEnd:
		size, err := r.f.totalSize()
		if err != nil {
			return 0, err
		}
		r.pos = size + offset
	}
	return r.pos, nil
}

func contentLength(h http.Header) int64 {
	n, err := strconv.ParseInt(h.Get("Content-Length"), 10, 64)
	if err != nil {
		return -1
	}
	return n
}
