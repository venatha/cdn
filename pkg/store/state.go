package store

import (
	"cdn/pkg/mesh"
	"cdn/pkg/snapshot/snapshotv1"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"strings"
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
	return writeFile(path, data)
}

func (s *Store) loadPurge() {
	data, err := os.ReadFile(s.purgePath)
	if errors.Is(err, os.ErrNotExist) {
		log.WithFields(log.Fields{"path": s.purgePath}).Info("No applied purge recorded")
		return
	}
	if err == nil {
		s.appliedPurge, err = strconv.ParseUint(strings.TrimSpace(string(data)), 10, 64)
	}
	if err != nil {
		log.WithFields(log.Fields{"path": s.purgePath}).WithError(err).Error("Failed to read applied purge")
		return
	}
	log.WithFields(log.Fields{"path": s.purgePath, "seq": s.appliedPurge}).Info("Loaded applied purge")
}

// savePurge records seq as applied. If writing fails the edge restarts from an older seq and purges are replayed.
func (s *Store) savePurge(seq uint64) {
	s.mu.Lock()
	s.appliedPurge = seq
	s.mu.Unlock()

	if err := writeFile(s.purgePath, []byte(strconv.FormatUint(seq, 10))); err != nil {
		log.WithFields(log.Fields{"path": s.purgePath, "seq": seq}).WithError(err).Error("Failed to write applied purge")
	}
}

func (s *Store) loadRouting() {
	routing := &snapshotv1.Routing{}
	if loadMessage(s.routingPath, routing) {
		s.routing = routing
		log.WithFields(log.Fields{"path": s.routingPath, "prefixes": len(routing.Prefixes), "unicast": len(routing.Unicast)}).Info("Loaded routing")
	}
}

// saveRouting keeps the routing so the agent can announce after a restart while the distributor is unreachable.
func (s *Store) saveRouting(routing *snapshotv1.Routing) {
	s.mu.Lock()
	s.routing = routing
	s.mu.Unlock()
	saveMessage(s.routingPath, routing)
}

func (s *Store) loadRegions() {
	regions := &snapshotv1.Regions{}
	if loadMessage(s.regionsPath, regions) && s.OnRegions != nil {
		s.OnRegions(regions)
	}
}

// saveRegions keeps the region list so a restarted edge forwards to pull zones while the distributor is unreachable.
func (s *Store) saveRegions(regions *snapshotv1.Regions) {
	if s.OnRegions != nil {
		s.OnRegions(regions)
	}
	saveMessage(s.regionsPath, regions)
}

func loadMessage(path string, m proto.Message) bool {
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		log.WithFields(log.Fields{"path": path}).Info("Nothing recorded")
		return false
	}
	if err == nil {
		err = proto.Unmarshal(data, m)
	}
	if err != nil {
		log.WithFields(log.Fields{"path": path}).WithError(err).Error("Failed to read state")
		return false
	}
	return true
}

func saveMessage(path string, m proto.Message) {
	data, err := proto.Marshal(m)
	if err == nil {
		err = writeFile(path, data)
	}
	if err != nil {
		log.WithFields(log.Fields{"path": path}).WithError(err).Error("Failed to write state")
	}
}

func (s *Store) loadMesh() {
	if s.keys == nil {
		return
	}
	data, err := os.ReadFile(s.meshPath)
	if errors.Is(err, os.ErrNotExist) {
		log.WithFields(log.Fields{"path": s.meshPath}).Info("No mesh certificate recorded")
		return
	}
	var st mesh.State
	if err == nil {
		err = json.Unmarshal(data, &st)
	}
	if err == nil {
		st.KeyPem = fernet.VerifyAndDecrypt(st.KeyPem, 0, s.keys)
		if st.KeyPem == nil {
			err = errors.New("failed to decrypt key")
		}
	}
	if err == nil {
		err = s.Mesh.Load(st)
	}
	if err != nil {
		log.WithFields(log.Fields{"path": s.meshPath}).WithError(err).Error("Failed to read mesh certificate")
		return
	}
	log.WithFields(log.Fields{"path": s.meshPath}).Info("Loaded mesh certificate")
}

// applyMesh installs a new CA bundle or certificate and saves it, so the node stays in the ring while the distributor is unreachable.
func (s *Store) applyMesh(m *snapshotv1.Mesh) {
	st, changed, err := s.Mesh.Apply(m)
	if err != nil {
		log.WithError(err).Error("Failed to apply mesh certificate")
		return
	}
	if !changed {
		return
	}
	log.WithFields(log.Fields{"ca": len(m.CaPem) > 0, "certificate": len(m.CertPem) > 0}).Info("Mesh certificate updated")
	if s.keys == nil || st.KeyPem == nil {
		return
	}

	st.KeyPem, err = fernet.EncryptAndSign(st.KeyPem, s.keys[0])
	var data []byte
	if err == nil {
		data, err = json.Marshal(st)
	}
	if err == nil {
		err = writeFile(s.meshPath, data)
	}
	if err != nil {
		log.WithFields(log.Fields{"path": s.meshPath}).WithError(err).Error("Failed to write mesh certificate")
	}
}

func writeFile(path string, data []byte) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return err
	}

	f, err := os.CreateTemp(filepath.Dir(path), filepath.Base(path)+"-*")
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
