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
	Key      string      `json:"key"`
	Domain   string      `json:"domain"`
	Status   int         `json:"status"`
	Header   http.Header `json:"header"`
	StoredAt time.Time   `json:"stored_at"`
	Expires  time.Time   `json:"expires"`
}

func (c *Cache) objectPath(name string) string {
	return filepath.Join(c.cfg.Dir, name[0:2], name[2:4], name)
}

func (c *Cache) tmpDir() string {
	return filepath.Join(c.cfg.Dir, "tmp")
}

func (c *Cache) createFile(e *entry, header http.Header) (*os.File, error) {
	f, err := os.CreateTemp(c.tmpDir(), "fill-*")
	if err != nil {
		return nil, err
	}

	meta := fileMeta{
		Key:      e.key,
		Domain:   e.domain,
		Status:   e.status,
		Header:   header,
		StoredAt: e.storedAt,
		Expires:  e.expires,
	}
	if err := writeMeta(f, meta); err != nil {
		f.Close()
		os.Remove(f.Name())
		return nil, err
	}
	return f, nil
}

func (c *Cache) commitFile(f *os.File, name string) error {
	path := c.objectPath(name)

	err := f.Close()
	if err == nil {
		err = os.MkdirAll(filepath.Dir(path), 0o755)
	}
	if err == nil {
		err = os.Rename(f.Name(), path)
	}
	if err != nil {
		os.Remove(f.Name())
	}
	return err
}

func (c *Cache) writeFile(name string, e *entry, header http.Header, body []byte) error {
	f, err := c.createFile(e, header)
	if err != nil {
		return err
	}
	if _, err := f.Write(body); err != nil {
		f.Close()
		os.Remove(f.Name())
		return err
	}
	return c.commitFile(f, name)
}

func writeMeta(w io.Writer, meta fileMeta) error {
	data, err := json.Marshal(meta)
	if err != nil {
		return err
	}

	prefix := make([]byte, 8)
	copy(prefix, fileMagic)
	binary.BigEndian.PutUint32(prefix[4:], uint32(len(data)))

	_, err = w.Write(append(prefix, data...))
	return err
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
		Status: meta.Status,
		Header: meta.Header,
		File:   f,
		Offset: offset,
		Size:   info.Size() - offset,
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

	return &entry{
		key:      meta.Key,
		domain:   meta.Domain,
		status:   meta.Status,
		size:     info.Size() - offset,
		storedAt: meta.StoredAt,
		expires:  meta.Expires,
		file:     filepath.Base(path),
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
		if err != nil || start.After(e.expires) {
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
		if old, ok := c.entries[e.key]; ok {
			files = append(files, c.removeLocked(old))
		}
		c.entries[e.key] = e
		c.addDiskLocked(e)
	}
	files = append(files, c.enforceDiskLocked("", 0)...)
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
