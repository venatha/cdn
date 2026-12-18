package distributor

import (
	"cdn/pkg/database"
	"cdn/pkg/snapshot/snapshotv1"
	"errors"
	"fmt"

	"github.com/fernet/fernet-go"
	log "github.com/sirupsen/logrus"
	"google.golang.org/protobuf/proto"
)

// load restores the latest snapshot and replays the deltas after it.
func (d *Distributor) load() error {
	snap, err := d.db.GetConfigSnapshot()
	if err != nil && !errors.Is(err, database.ErrNotFound) {
		return err
	}
	if snap != nil {
		var s snapshotv1.Snapshot
		if err := proto.Unmarshal(snap.Snapshot, &s); err != nil {
			return err
		}
		if err := d.unseal(s.Certificates); err != nil {
			return err
		}
		d.version = s.Version
		d.snapshotVersion = s.Version
		for _, dom := range s.Domains {
			d.domains[dom.Hostname] = dom
		}
		for _, c := range s.Certificates {
			d.certs[c.Hostname] = c
		}
	}

	versions, err := d.db.GetConfigVersions()
	if err != nil {
		return err
	}
	for _, v := range versions {
		var delta snapshotv1.Delta
		if err := proto.Unmarshal(v.Delta, &delta); err != nil {
			return err
		}
		if err := d.unseal(delta.UpsertedCertificates); err != nil {
			return err
		}
		d.addHistoryLocked(&delta)
		if delta.Version <= d.version {
			continue
		}
		if delta.FromVersion != d.version {
			return fmt.Errorf("delta %d is from version %d, loaded version is %d", delta.Version, delta.FromVersion, d.version)
		}
		applyDelta(d.domains, d.certs, &delta)
		d.version = delta.Version
	}

	metricVersion.Set(float64(d.version))
	log.WithFields(log.Fields{
		"version":      d.version,
		"domains":      len(d.domains),
		"certificates": len(d.certs),
		"history":      len(d.history),
	}).Info("Loaded config versions")
	return nil
}

func (d *Distributor) persistLocked(delta *snapshotv1.Delta, domains map[string]*snapshotv1.Domain, certs map[string]*snapshotv1.Certificate) error {
	sealed := proto.Clone(delta).(*snapshotv1.Delta)
	sealed.UpsertedCertificates = d.seal(delta.UpsertedCertificates)
	deltaBytes, err := proto.Marshal(sealed)
	if err != nil {
		return err
	}

	var snapBytes []byte
	if delta.Version-d.snapshotVersion >= snapshotEvery || d.snapshotVersion == 0 {
		if snapBytes, err = d.marshalSnapshot(delta.Version, domains, certs); err != nil {
			return err
		}
	}
	if err := d.db.SaveConfigVersion(delta.Version, deltaBytes, snapBytes, keepVersions); err != nil {
		return err
	}
	if snapBytes != nil {
		d.snapshotVersion = delta.Version
	}
	return nil
}

func (d *Distributor) saveSnapshot() error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.version == d.snapshotVersion {
		return nil
	}
	snapBytes, err := d.marshalSnapshot(d.version, d.domains, d.certs)
	if err != nil {
		return err
	}
	if err := d.db.SaveConfigSnapshot(d.version, snapBytes); err != nil {
		return err
	}
	d.snapshotVersion = d.version
	log.WithFields(log.Fields{"version": d.version}).Info("Saved config snapshot")
	return nil
}

func (d *Distributor) marshalSnapshot(version uint64, domains map[string]*snapshotv1.Domain, certs map[string]*snapshotv1.Certificate) ([]byte, error) {
	snap := snapshotFor(version, domains, certs)
	snap.Certificates = d.seal(snap.Certificates)
	return proto.Marshal(snap)
}

func (d *Distributor) addHistoryLocked(delta *snapshotv1.Delta) {
	d.history = append(d.history, delta)
	if len(d.history) > keepVersions {
		d.history = d.history[len(d.history)-keepVersions:]
	}
}

// updateFor returns what an agent at version needs to reach the current version, or nil if it is current.
func (d *Distributor) updateFor(version uint64) *snapshotv1.Update {
	d.mu.RLock()
	defer d.mu.RUnlock()

	if version == d.version || d.version == 0 {
		return nil
	}
	for i, delta := range d.history {
		if delta.FromVersion == version {
			return &snapshotv1.Update{Update: &snapshotv1.Update_Delta{Delta: mergeDeltas(d.history[i:])}}
		}
	}
	return &snapshotv1.Update{Update: &snapshotv1.Update_Snapshot{Snapshot: snapshotFor(d.version, d.domains, d.certs)}}
}

func mergeDeltas(deltas []*snapshotv1.Delta) *snapshotv1.Delta {
	if len(deltas) == 1 {
		return deltas[0]
	}
	domains := map[string]*snapshotv1.Domain{}
	certs := map[string]*snapshotv1.Certificate{}
	deletedDomains := map[string]bool{}
	deletedCerts := map[string]bool{}
	for _, delta := range deltas {
		for _, dom := range delta.UpsertedDomains {
			domains[dom.Hostname] = dom
			delete(deletedDomains, dom.Hostname)
		}
		for _, name := range delta.DeletedDomains {
			delete(domains, name)
			deletedDomains[name] = true
		}
		for _, c := range delta.UpsertedCertificates {
			certs[c.Hostname] = c
			delete(deletedCerts, c.Hostname)
		}
		for _, name := range delta.DeletedCertificates {
			delete(certs, name)
			deletedCerts[name] = true
		}
	}

	merged := &snapshotv1.Delta{FromVersion: deltas[0].FromVersion, Version: deltas[len(deltas)-1].Version}
	for _, name := range sortedKeys(domains) {
		merged.UpsertedDomains = append(merged.UpsertedDomains, domains[name])
	}
	merged.DeletedDomains = sortedKeys(deletedDomains)
	for _, name := range sortedKeys(certs) {
		merged.UpsertedCertificates = append(merged.UpsertedCertificates, certs[name])
	}
	merged.DeletedCertificates = sortedKeys(deletedCerts)
	return merged
}

func applyDelta(domains map[string]*snapshotv1.Domain, certs map[string]*snapshotv1.Certificate, delta *snapshotv1.Delta) {
	for _, dom := range delta.UpsertedDomains {
		domains[dom.Hostname] = dom
	}
	for _, name := range delta.DeletedDomains {
		delete(domains, name)
	}
	for _, c := range delta.UpsertedCertificates {
		certs[c.Hostname] = c
	}
	for _, name := range delta.DeletedCertificates {
		delete(certs, name)
	}
}

func snapshotFor(version uint64, domains map[string]*snapshotv1.Domain, certs map[string]*snapshotv1.Certificate) *snapshotv1.Snapshot {
	snap := &snapshotv1.Snapshot{Version: version}
	for _, name := range sortedKeys(domains) {
		snap.Domains = append(snap.Domains, domains[name])
	}
	for _, name := range sortedKeys(certs) {
		snap.Certificates = append(snap.Certificates, certs[name])
	}
	return snap
}

// seal returns copies of certs with their private keys fernet-encrypted for storage.
func (d *Distributor) seal(certs []*snapshotv1.Certificate) []*snapshotv1.Certificate {
	sealed := make([]*snapshotv1.Certificate, len(certs))
	for i, c := range certs {
		key, err := fernet.EncryptAndSign(c.KeyPem, d.keys[0])
		if err != nil {
			log.WithFields(log.Fields{"domain": c.Hostname}).WithError(err).Fatal("Failed to encrypt certificate key")
		}
		sealed[i] = &snapshotv1.Certificate{Hostname: c.Hostname, CertPem: c.CertPem, KeyPem: key}
	}
	return sealed
}

func (d *Distributor) unseal(certs []*snapshotv1.Certificate) error {
	for _, c := range certs {
		key := fernet.VerifyAndDecrypt(c.KeyPem, 0, d.keys)
		if key == nil {
			return fmt.Errorf("failed to decrypt stored key for %s", c.Hostname)
		}
		c.KeyPem = key
	}
	return nil
}
