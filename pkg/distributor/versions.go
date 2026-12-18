package distributor

import (
	"cdn/pkg/database"
	"cdn/pkg/snapshot/snapshotv1"
	"errors"
	"fmt"
	"maps"

	"github.com/fernet/fernet-go"
	log "github.com/sirupsen/logrus"
	"google.golang.org/protobuf/proto"
)

// load restores the promoted state from the stored snapshot, then replays the deltas after it to rebuild
// the promoted and latest states.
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
		d.promoted = s.Version
		d.snapshotVersion = s.Version
		for _, dom := range s.Domains {
			d.promotedDomains[dom.Hostname] = dom
		}
		for _, c := range s.Certificates {
			d.promotedCerts[c.Hostname] = c
		}
	}

	state, err := d.db.GetRolloutState()
	if err != nil {
		return err
	}
	d.halted, d.rolledBack, d.reason = state.IsHalted, state.IsRolledBack, state.Reason

	d.version = d.promoted
	d.domains = maps.Clone(d.promotedDomains)
	d.certs = maps.Clone(d.promotedCerts)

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
		if delta.Version <= state.PromotedVersion {
			applyDelta(d.promotedDomains, d.promotedCerts, &delta)
			d.promoted = delta.Version
		}
	}

	d.updateMetricsLocked()
	log.WithFields(log.Fields{
		"version":          d.version,
		"promoted_version": d.promoted,
		"domains":          len(d.domains),
		"certificates":     len(d.certs),
		"history":          len(d.history),
	}).Info("Loaded config versions")
	return nil
}

// pruneFloor is the newest version whose delta is no longer needed: older than the last keepVersions,
// and not needed to rebuild the promoted state from the snapshot or move it forward.
func (d *Distributor) pruneFloor(keepFrom uint64) uint64 {
	if d.version <= keepVersions {
		return 0
	}
	return min(keepFrom, d.version-keepVersions)
}

func (d *Distributor) persistLocked(delta *snapshotv1.Delta) error {
	sealed := proto.Clone(delta).(*snapshotv1.Delta)
	sealed.UpsertedCertificates = d.seal(delta.UpsertedCertificates)
	deltaBytes, err := proto.Marshal(sealed)
	if err != nil {
		return err
	}
	return d.db.SaveConfigVersion(delta.Version, deltaBytes, d.pruneFloor(d.snapshotVersion))
}

func (d *Distributor) saveSnapshot() error {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.saveSnapshotLocked()
}

// saveSnapshotLocked stores the promoted state, which restarts rebuild from.
func (d *Distributor) saveSnapshotLocked() error {
	if d.promoted == d.snapshotVersion {
		return nil
	}
	snap := snapshotFor(d.promoted, d.promotedDomains, d.promotedCerts)
	snap.Certificates = d.seal(snap.Certificates)
	snapBytes, err := proto.Marshal(snap)
	if err != nil {
		return err
	}
	if err := d.db.SaveConfigSnapshot(d.promoted, snapBytes); err != nil {
		return err
	}
	d.snapshotVersion = d.promoted
	log.WithFields(log.Fields{"version": d.promoted}).Info("Saved config snapshot")
	return nil
}

func (d *Distributor) addHistoryLocked(delta *snapshotv1.Delta) {
	d.history = append(d.history, delta)
	floor := d.pruneFloor(d.promoted)
	i := 0
	for i < len(d.history) && d.history[i].Version <= floor {
		i++
	}
	d.history = d.history[i:]
}

// targetLocked is the version a region's nodes should run: canaries run the latest unless rolled back,
// everyone else runs the promoted version.
func (d *Distributor) targetLocked(regionId string) (uint64, map[string]*snapshotv1.Domain, map[string]*snapshotv1.Certificate) {
	if d.canary[regionId] && !d.rolledBack {
		return d.version, d.domains, d.certs
	}
	return d.promoted, d.promotedDomains, d.promotedCerts
}

// updateFor returns what a node at version needs to reach its region's target, or nil if it is there.
// Nodes ahead of their target (rolled back or no longer canary) get a snapshot of the target.
func (d *Distributor) updateFor(version uint64, regionId string) *snapshotv1.Update {
	d.mu.RLock()
	defer d.mu.RUnlock()

	target, domains, certs := d.targetLocked(regionId)
	if version == target || target == 0 {
		return nil
	}
	if version < target {
		for i, delta := range d.history {
			if delta.FromVersion != version {
				continue
			}
			for j := i; j < len(d.history); j++ {
				if d.history[j].Version == target {
					return &snapshotv1.Update{Update: &snapshotv1.Update_Delta{Delta: mergeDeltas(d.history[i : j+1])}}
				}
			}
			break
		}
	}
	return &snapshotv1.Update{Update: &snapshotv1.Update_Snapshot{Snapshot: snapshotFor(target, domains, certs)}}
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
