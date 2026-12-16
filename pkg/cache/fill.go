package cache

import (
	"context"
	"errors"
	"io"
	"net/http"
	"os"
	"strconv"
	"sync"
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
)

type fill struct {
	c           *Cache
	key         string
	domain      string
	maxBytes    int64
	ttl         time.Duration
	started     time.Time
	cancel      context.CancelFunc
	timer       *time.Timer
	proxyHeader http.Header

	mu       sync.Mutex
	cond     *sync.Cond
	state    fillState
	status   int
	header   http.Header
	length   int64
	storable bool
	buf      []byte
	file     *os.File
	offset   int64
	size     int64
	done     bool
	failed   bool
	refs     int
}

func (c *Cache) joinFill(key, domain string, maxBytes int64, ttl time.Duration) (*fill, bool) {
	c.fillMu.Lock()
	defer c.fillMu.Unlock()

	if f, ok := c.fills[key]; ok {
		f.mu.Lock()
		f.refs++
		f.mu.Unlock()
		metricCacheCollapsed.Inc()
		return f, false
	}

	f := &fill{
		c:           c,
		key:         key,
		domain:      domain,
		maxBytes:    maxBytes,
		ttl:         ttl,
		started:     time.Now(),
		proxyHeader: http.Header{},
		length:      -1,
		refs:        2,
	}
	f.cond = sync.NewCond(&f.mu)
	c.fills[key] = f
	return f, true
}

func (c *Cache) endFill(f *fill) {
	c.fillMu.Lock()
	if c.fills[f.key] == f {
		delete(c.fills, f.key)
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
	switch {
	case status == http.StatusOK && f.length <= f.c.cfg.MaxObjectBytes:
		f.state, f.storable = fillStreaming, true
	case status >= 500:
		f.state = fillStreaming
	default:
		f.state = fillPass
	}
	state := f.state
	f.cond.Broadcast()
	f.mu.Unlock()

	if state == fillPass {
		f.c.markPass(f.key)
		f.cancel()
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
	if f.state != fillStreaming || f.failed {
		f.mu.Unlock()
		return 0, errFillFailed
	}

	if f.file == nil && f.size+int64(len(b)) <= memoryObjectMax {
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
			logDiskError(f.key, err)
			return 0, errFillFailed
		}
	}
	file := f.file
	f.mu.Unlock()

	_, err := file.Write(b)

	f.mu.Lock()
	defer f.mu.Unlock()
	defer f.cond.Broadcast()

	if err != nil {
		f.failed = true
		logDiskError(f.key, err)
		return 0, errFillFailed
	}
	f.size += int64(len(b))
	if f.size > f.c.cfg.MaxObjectBytes {
		f.storable = false
	}
	return len(b), nil
}

func (f *fill) spillLocked() error {
	meta := fileMeta{
		Key:      f.key,
		Domain:   f.domain,
		Status:   f.status,
		Header:   f.header,
		StoredAt: f.started,
		Expires:  f.started.Add(f.ttl),
	}

	file, offset, err := f.c.createFile(meta)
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
	case f.state == fillPass:
		result = "pass"
	case f.failed:
		result = "error"
	}
	store := f.state == fillStreaming && f.storable && !f.failed
	f.cond.Broadcast()
	f.mu.Unlock()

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
	e := &entry{
		key:      f.key,
		domain:   f.domain,
		maxBytes: f.maxBytes,
		status:   f.status,
		size:     f.size,
		storedAt: f.started,
		expires:  f.started.Add(f.ttl),
	}

	c.mu.Lock()
	toDisk := c.usesLocked(f.key) >= c.cfg.DiskMinUses
	c.mu.Unlock()

	name := fileName(e.key, e.storedAt)
	if f.file == nil {
		e.header, e.body = f.header, f.buf
		if toDisk {
			if err := c.writeFile(name, metaFor(e, f.header), f.buf); err != nil {
				logDiskError(e.key, err)
			} else {
				e.file = name
			}
		}
	} else {
		if !toDisk {
			removeFiles(f.file.Name())
			return false
		}
		if err := c.moveFile(f.file.Name(), name); err != nil {
			logDiskError(e.key, err)
			removeFiles(f.file.Name())
			return false
		}
		e.file = name
	}

	files := c.insert(e)
	if e.body != nil {
		metricCacheAdmissions.WithLabelValues("memory").Inc()
	}
	if e.file != "" {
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

func logDiskError(key string, err error) {
	log.WithFields(log.Fields{"key": key}).WithError(err).Error("Failed to write cached object to disk")
	metricCacheDiskErrors.Inc()
}
