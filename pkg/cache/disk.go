package cache

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"io/fs"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"

	log "github.com/sirupsen/logrus"
)

const (
	fileMagic   = "CDN1"
	maxMetaSize = 1 << 20
)

type fileMeta struct {
	Key            string        `json:"key"`
	BaseKey        string        `json:"base_key"`
	Domain         string        `json:"domain"`
	Status         int           `json:"status"`
	Header         http.Header   `json:"header"`
	StoredAt       time.Time     `json:"stored_at"`
	Expires        time.Time     `json:"expires"`
	Swr            time.Duration `json:"swr"`
	Sie            time.Duration `json:"sie"`
	MustRevalidate bool          `json:"must_revalidate"`
	Vary           []string      `json:"vary"`
	Length         int64         `json:"length,omitempty"`
}

func metaFor(e *entry, header http.Header) fileMeta {
	return fileMeta{
		Key:            e.key,
		BaseKey:        e.baseKey,
		Domain:         e.domain,
		Status:         e.status,
		Header:         header,
		StoredAt:       e.storedAt,
		Expires:        e.expires,
		Swr:            e.swr,
		Sie:            e.sie,
		MustRevalidate: e.mustRevalidate,
		Vary:           e.vary,
		Length:         e.length,
	}
}

func createFile(d *disk, meta fileMeta) (*os.File, int64, error) {
	f, err := os.CreateTemp(d.tmpDir(), "fill-*")
	if err != nil {
		return nil, 0, err
	}

	offset, err := writeMeta(f, meta)
	if err != nil {
		f.Close()
		os.Remove(f.Name())
		return nil, 0, err
	}
	return f, offset, nil
}

func moveFile(d *disk, tmpPath, name string) error {
	path := d.objectPath(name)
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	return os.Rename(tmpPath, path)
}

func writeFile(d *disk, name string, meta fileMeta, body []byte) error {
	f, _, err := createFile(d, meta)
	if err != nil {
		return err
	}

	_, err = f.Write(body)
	if closeErr := f.Close(); err == nil {
		err = closeErr
	}
	if err == nil {
		err = moveFile(d, f.Name(), name)
	}
	if err != nil {
		os.Remove(f.Name())
	}
	return err
}

func writeMeta(w io.Writer, meta fileMeta) (int64, error) {
	data, err := json.Marshal(meta)
	if err != nil {
		return 0, err
	}

	prefix := make([]byte, 8)
	copy(prefix, fileMagic)
	binary.BigEndian.PutUint32(prefix[4:], uint32(len(data)))

	n, err := w.Write(append(prefix, data...))
	return int64(n), err
}

func readMeta(r io.Reader) (fileMeta, int64, error) {
	var meta fileMeta

	prefix := make([]byte, 8)
	if _, err := io.ReadFull(r, prefix); err != nil {
		return meta, 0, err
	}
	if string(prefix[:4]) != fileMagic {
		return meta, 0, errors.New("not a cache file")
	}

	size := binary.BigEndian.Uint32(prefix[4:])
	if size > maxMetaSize {
		return meta, 0, errors.New("cache file metadata too large")
	}

	data := make([]byte, size)
	if _, err := io.ReadFull(r, data); err != nil {
		return meta, 0, err
	}
	if err := json.Unmarshal(data, &meta); err != nil {
		return meta, 0, err
	}
	return meta, int64(8 + size), nil
}

func openObject(path string) (*Object, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}

	meta, offset, err := readMeta(f)
	if err != nil {
		f.Close()
		return nil, err
	}

	info, err := f.Stat()
	if err != nil {
		f.Close()
		return nil, err
	}

	return &Object{
		Status:   meta.Status,
		Header:   meta.Header,
		StoredAt: meta.StoredAt,
		File:     f,
		Offset:   offset,
		Size:     info.Size() - offset,
	}, nil
}

func loadEntry(path string) (*entry, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()

	meta, offset, err := readMeta(f)
	if err != nil {
		return nil, err
	}

	info, err := f.Stat()
	if err != nil {
		return nil, err
	}

	if meta.BaseKey == "" {
		meta.BaseKey = meta.Key
	}

	return &entry{
		key:            meta.Key,
		baseKey:        meta.BaseKey,
		domain:         meta.Domain,
		status:         meta.Status,
		size:           info.Size() - offset,
		storedAt:       meta.StoredAt,
		expires:        meta.Expires,
		etag:           meta.Header.Get("ETag"),
		lastModified:   meta.Header.Get("Last-Modified"),
		swr:            meta.Swr,
		sie:            meta.Sie,
		mustRevalidate: meta.MustRevalidate,
		vary:           meta.Vary,
		length:         meta.Length,
		file:           filepath.Base(path),
	}, nil
}

func (c *Cache) scan() {
	start := time.Now()
	found := make([][]*entry, len(c.disks))

	var wg sync.WaitGroup
	for i, d := range c.disks {
		wg.Go(func() {
			capacity, err := c.checkDisk(d.path)
			if err == nil {
				found[i], err = scanDisk(d)
			}
			if err != nil {
				d.failed = true
				log.WithFields(log.Fields{"disk": d.path}).WithError(err).Error("Cache disk unavailable")
				return
			}
			d.capacity = capacity
		})
	}
	wg.Wait()

	var all []*entry
	for _, entries := range found {
		all = append(all, entries...)
	}
	sort.Slice(all, func(i, j int) bool {
		return all[i].storedAt.Before(all[j].storedAt)
	})

	c.mu.Lock()
	var files []string
	for _, e := range all {
		files = append(files, c.insertLocked(e)...)
	}
	c.updateGaugesLocked()
	for _, d := range c.disks {
		if !d.failed {
			log.WithFields(log.Fields{
				"disk":     d.path,
				"capacity": d.capacity,
				"objects":  d.lru.Len(),
				"bytes":    d.bytes,
			}).Info("Cache disk ready")
		}
	}
	c.mu.Unlock()

	removeFiles(files...)

	log.WithFields(log.Fields{
		"disks":       len(c.disks),
		"duration_ms": time.Since(start).Milliseconds(),
	}).Info("Cache scan complete")
}

func scanDisk(d *disk) ([]*entry, error) {
	if err := os.RemoveAll(d.tmpDir()); err != nil {
		return nil, err
	}
	if err := os.MkdirAll(d.tmpDir(), 0o755); err != nil {
		return nil, err
	}

	var found []*entry
	err := filepath.WalkDir(d.path, func(path string, de fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if path == d.path {
			return nil
		}
		if filepath.Dir(path) == d.path && !isShardDir(de) {
			if de.IsDir() {
				return filepath.SkipDir
			}
			return nil
		}
		if de.IsDir() {
			return nil
		}

		e, err := loadEntry(path)
		if err != nil {
			removeFiles(path)
			return nil
		}
		e.disk = d
		found = append(found, e)
		return nil
	})
	return found, err
}
