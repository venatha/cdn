package cache

import (
	"net/http"
	"os"
	"time"

	log "github.com/sirupsen/logrus"
)

type Writer struct {
	c      *Cache
	e      *entry
	header http.Header
	toDisk bool
	buf    []byte
	file   *os.File
	done   bool
}

func (c *Cache) NewWriter(key, domain string, maxBytes int64, status int, header http.Header, ttl time.Duration) *Writer {
	c.mu.Lock()
	toDisk := c.usesLocked(key) >= c.cfg.DiskMinUses
	c.mu.Unlock()

	now := time.Now()
	return &Writer{
		c: c,
		e: &entry{
			key:      key,
			domain:   domain,
			maxBytes: maxBytes,
			status:   status,
			storedAt: now,
			expires:  now.Add(ttl),
		},
		header: header,
		toDisk: toDisk,
	}
}

func (w *Writer) Write(b []byte) {
	if w.done {
		return
	}

	w.e.size += int64(len(b))
	if w.e.size > w.c.cfg.MaxObjectBytes {
		w.Abort()
		return
	}

	if w.file == nil && w.e.size <= memoryObjectMax {
		w.buf = append(w.buf, b...)
		return
	}

	if !w.toDisk {
		w.Abort()
		return
	}

	if w.file == nil {
		f, err := w.c.createFile(w.e, w.header)
		if err != nil {
			w.diskError(err)
			return
		}
		w.file = f
		if _, err := w.file.Write(w.buf); err != nil {
			w.diskError(err)
			return
		}
		w.buf = nil
	}

	if _, err := w.file.Write(b); err != nil {
		w.diskError(err)
	}
}

func (w *Writer) Commit() {
	if w.done {
		return
	}
	w.done = true
	e := w.e

	if w.file != nil {
		name := fileName(e.key, e.storedAt)
		if err := w.c.commitFile(w.file, name); err != nil {
			w.logDiskError(err)
			return
		}
		e.file = name
	} else {
		e.header, e.body = w.header, w.buf
		if w.toDisk {
			name := fileName(e.key, e.storedAt)
			if err := w.c.writeFile(name, e, w.header, w.buf); err != nil {
				w.logDiskError(err)
			} else {
				e.file = name
			}
		}
	}

	files := w.c.insert(e)
	if e.body != nil {
		metricCacheAdmissions.WithLabelValues("memory").Inc()
	}
	if e.file != "" {
		metricCacheAdmissions.WithLabelValues("disk").Inc()
	}
	removeFiles(files...)
}

func (w *Writer) Abort() {
	if w.done {
		return
	}
	w.done = true
	w.buf = nil
	if w.file != nil {
		w.file.Close()
		removeFiles(w.file.Name())
	}
}

func (w *Writer) diskError(err error) {
	w.logDiskError(err)
	w.Abort()
}

func (w *Writer) logDiskError(err error) {
	log.WithFields(log.Fields{"key": w.e.key}).WithError(err).Error("Failed to write cached object to disk")
	metricCacheDiskErrors.Inc()
}
