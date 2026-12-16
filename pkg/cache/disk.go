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
}

func (c *Cache) objectPath(name string) string {
	return filepath.Join(c.cfg.Dir, name[0:2], name[2:4], name)
}

func (c *Cache) tmpDir() string {
	return filepath.Join(c.cfg.Dir, "tmp")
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
	}
}

func (c *Cache) createFile(meta fileMeta) (*os.File, int64, error) {
	f, err := os.CreateTemp(c.tmpDir(), "fill-*")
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

func (c *Cache) moveFile(tmpPath, name string) error {
	path := c.objectPath(name)
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	return os.Rename(tmpPath, path)
}

func (c *Cache) writeFile(name string, meta fileMeta, body []byte) error {
	f, _, err := c.createFile(meta)
	if err != nil {
		return err
	}

	_, err = f.Write(body)
	if closeErr := f.Close(); err == nil {
		err = closeErr
	}
	if err == nil {
		err = c.moveFile(f.Name(), name)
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
		file:           filepath.Base(path),
	}, nil
}

func (c *Cache) scan() error {
	start := time.Now()

	if err := os.RemoveAll(c.tmpDir()); err != nil {
		return err
	}
	if err := os.MkdirAll(c.tmpDir(), 0o755); err != nil {
		return err
	}

	var found []*entry
	err := filepath.WalkDir(c.cfg.Dir, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			if path == c.tmpDir() {
				return filepath.SkipDir
			}
			return nil
		}

		e, err := loadEntry(path)
		if err != nil {
			removeFiles(path)
			return nil
		}
		found = append(found, e)
		return nil
	})
	if err != nil {
		return err
	}

	sort.Slice(found, func(i, j int) bool {
		return found[i].storedAt.Before(found[j].storedAt)
	})

	c.mu.Lock()
	var files []string
	for _, e := range found {
		files = append(files, c.insertLocked(e)...)
	}
	c.updateGaugesLocked()
	objects, bytes := c.diskLRU.Len(), c.diskBytes
	c.mu.Unlock()

	removeFiles(files...)

	log.WithFields(log.Fields{
		"dir":         c.cfg.Dir,
		"objects":     objects,
		"bytes":       bytes,
		"duration_ms": time.Since(start).Milliseconds(),
	}).Info("Cache scan complete")
	return nil
}
