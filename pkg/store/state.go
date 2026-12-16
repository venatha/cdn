package store

import (
	"cdn/pkg/snapshot/snapshotv1"
	"errors"
	"os"
	"path/filepath"
	"time"

	"github.com/fernet/fernet-go"
	log "github.com/sirupsen/logrus"
	"google.golang.org/protobuf/proto"
)

const saveInterval = 10 * time.Second

func (s *Store) loadState() {
	if s.statePath == "" {
		return
	}

	data, err := os.ReadFile(s.statePath)
	if errors.Is(err, os.ErrNotExist) {
		log.WithFields(log.Fields{"path": s.statePath}).Info("No last-known-good snapshot")
		return
	}
	if err != nil {
		log.WithFields(log.Fields{"path": s.statePath}).WithError(err).Error("Failed to read last-known-good snapshot")
		return
	}

	var snap snapshotv1.Snapshot
	if err := proto.Unmarshal(data, &snap); err != nil {
		log.WithFields(log.Fields{"path": s.statePath}).WithError(err).Error("Failed to decode last-known-good snapshot")
		return
	}
	for _, c := range snap.Certificates {
		key := fernet.VerifyAndDecrypt(c.KeyPem, 0, s.keys)
		if key == nil {
			log.WithFields(log.Fields{"path": s.statePath, "certificate": c.Hostname}).Error("Failed to decrypt last-known-good snapshot")
			return
		}
		c.KeyPem = key
	}

	s.mu.Lock()
	err = s.applySnapshotLocked(&snap, "last_known_good")
	s.dirty = false
	s.mu.Unlock()
	if err != nil {
		return
	}
	log.WithFields(log.Fields{"path": s.statePath, "version": snap.Version}).Info("Loaded last-known-good snapshot")
}

func (s *Store) saveLoop() {
	for range time.Tick(saveInterval) {
		s.SaveState()
	}
}

func (s *Store) SaveState() {
	if s.statePath == "" {
		return
	}

	s.mu.Lock()
	if !s.dirty {
		s.mu.Unlock()
		return
	}
	snap := &snapshotv1.Snapshot{Version: s.version}
	for _, d := range s.domains {
		snap.Domains = append(snap.Domains, d)
	}
	for _, c := range s.certs {
		key, err := fernet.EncryptAndSign(c.KeyPem, s.keys[0])
		if err != nil {
			s.mu.Unlock()
			log.WithFields(log.Fields{"certificate": c.Hostname}).WithError(err).Error("Failed to encrypt certificate key")
			return
		}
		snap.Certificates = append(snap.Certificates, &snapshotv1.Certificate{Hostname: c.Hostname, CertPem: c.CertPem, KeyPem: key})
	}
	s.dirty = false
	s.mu.Unlock()

	if err := writeState(s.statePath, snap); err != nil {
		log.WithFields(log.Fields{"path": s.statePath}).WithError(err).Error("Failed to write last-known-good snapshot")
		s.mu.Lock()
		s.dirty = true
		s.mu.Unlock()
		return
	}
	log.WithFields(log.Fields{"path": s.statePath, "version": snap.Version}).Info("Saved last-known-good snapshot")
}

func writeState(path string, snap *snapshotv1.Snapshot) error {
	data, err := proto.Marshal(snap)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return err
	}

	f, err := os.CreateTemp(filepath.Dir(path), "snapshot-*")
	if err != nil {
		return err
	}
	_, err = f.Write(data)
	if err == nil {
		err = f.Sync()
	}
	if closeErr := f.Close(); err == nil {
		err = closeErr
	}
	if err == nil {
		err = os.Rename(f.Name(), path)
	}
	if err != nil {
		os.Remove(f.Name())
	}
	return err
}
