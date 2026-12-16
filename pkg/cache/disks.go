package cache

import (
	"container/list"
	"encoding/hex"
	"errors"
	"hash/fnv"
	"math"
	"os"
	"path/filepath"
	"syscall"
	"time"

	log "github.com/sirupsen/logrus"
)

const (
	fillPercent       = 85
	diskErrorLimit    = 3
	diskErrorWindow   = 60 * time.Second
	diskCheckInterval = 30 * time.Second
)

var (
	errNotMounted = errors.New("not a mount point")
	errNoDisk     = errors.New("no healthy cache disk")
)

type disk struct {
	path       string
	capacity   int64
	bytes      int64
	lru        *list.List
	failed     bool
	errors     int
	firstError time.Time
}

func (d *disk) objectPath(name string) string {
	return filepath.Join(d.path, name[0:2], name[2:4], name)
}

func (d *disk) tmpDir() string {
	return filepath.Join(d.path, "tmp")
}

func (c *Cache) checkDisk(path string) (int64, error) {
	if !c.mounted(path) {
		return 0, errNotMounted
	}
	if err := os.MkdirAll(filepath.Join(path, "tmp"), 0o755); err != nil {
		return 0, err
	}

	probe := filepath.Join(path, ".probe")
	if err := os.WriteFile(probe, []byte("ok"), 0o644); err != nil {
		return 0, err
	}
	if err := os.Remove(probe); err != nil {
		return 0, err
	}

	var fs syscall.Statfs_t
	if err := syscall.Statfs(path, &fs); err != nil {
		return 0, err
	}
	return int64(fs.Blocks) * int64(fs.Bsize) * fillPercent / 100, nil
}

func (c *Cache) mounted(path string) bool {
	if c.cfg.AllowUnmounted {
		return true
	}

	abs, err := filepath.Abs(path)
	if err != nil {
		return false
	}
	var st, parent syscall.Stat_t
	if syscall.Stat(abs, &st) != nil || syscall.Stat(filepath.Dir(abs), &parent) != nil {
		return false
	}
	return st.Dev != parent.Dev
}

func (c *Cache) diskFor(key string) *disk {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.pickDiskLocked(key)
}

func (c *Cache) pickDiskLocked(key string) *disk {
	var best *disk
	bestScore := math.Inf(-1)
	for _, d := range c.disks {
		if d.failed || d.capacity <= 0 {
			continue
		}

		h := fnv.New64a()
		h.Write([]byte(d.path))
		h.Write([]byte(key))
		u := (float64(h.Sum64()>>11) + 0.5) / (1 << 53)

		score := float64(d.capacity) / -math.Log(u)
		if score > bestScore {
			best, bestScore = d, score
		}
	}
	return best
}

func (c *Cache) diskError(d *disk, key string, err error) {
	log.WithFields(log.Fields{"disk": d.path, "key": key}).WithError(err).Error("Cache disk error")
	metricCacheDiskErrors.WithLabelValues(d.path).Inc()

	if errors.Is(err, syscall.ENOSPC) {
		c.mu.Lock()
		files := c.shrinkDiskLocked(d, d.bytes*9/10, "capacity")
		c.updateGaugesLocked()
		c.mu.Unlock()
		removeFiles(files...)
		return
	}

	mounted := c.mounted(d.path)

	c.mu.Lock()
	now := time.Now()
	if now.Sub(d.firstError) > diskErrorWindow {
		d.firstError, d.errors = now, 0
	}
	d.errors++
	fail := !d.failed && (!mounted || d.errors >= diskErrorLimit)
	if fail {
		c.failDiskLocked(d)
	}
	c.mu.Unlock()

	if fail {
		log.WithFields(log.Fields{"disk": d.path, "mounted": mounted}).Error("Cache disk failed")
	}
}

func (c *Cache) failDiskLocked(d *disk) {
	d.failed = true
	for d.lru.Len() > 0 {
		e := d.lru.Back().Value.(*entry)
		c.dropDiskLocked(e)
		if !e.inMemory() {
			c.forgetLocked(e)
		}
	}
	c.updateGaugesLocked()
}

func (c *Cache) restoreDisk(d *disk) {
	capacity, err := c.checkDisk(d.path)
	if err != nil {
		return
	}
	if err := wipeDisk(d.path); err != nil {
		log.WithFields(log.Fields{"disk": d.path}).WithError(err).Error("Failed to wipe cache disk")
		return
	}

	c.mu.Lock()
	d.capacity, d.failed, d.errors = capacity, false, 0
	c.updateGaugesLocked()
	c.mu.Unlock()

	log.WithFields(log.Fields{"disk": d.path, "capacity": capacity}).Info("Cache disk restored")
}

func (c *Cache) watchDisks() {
	for range time.Tick(diskCheckInterval) {
		for _, d := range c.disks {
			c.mu.Lock()
			failed := d.failed
			c.mu.Unlock()

			if failed {
				c.restoreDisk(d)
				continue
			}
			if !c.mounted(d.path) {
				c.diskError(d, "", errNotMounted)
			}
		}
	}
}

func wipeDisk(path string) error {
	children, err := os.ReadDir(path)
	if err != nil {
		return err
	}
	for _, child := range children {
		if child.Name() == "tmp" || isShardDir(child) {
			if err := os.RemoveAll(filepath.Join(path, child.Name())); err != nil {
				return err
			}
		}
	}
	return os.MkdirAll(filepath.Join(path, "tmp"), 0o755)
}

func isShardDir(d os.DirEntry) bool {
	if !d.IsDir() || len(d.Name()) != 2 {
		return false
	}
	_, err := hex.DecodeString(d.Name())
	return err == nil
}
