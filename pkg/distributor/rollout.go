package distributor

import (
	"time"

	log "github.com/sirupsen/logrus"
)

const (
	bake       = time.Minute
	nodeActive = 10 * time.Minute
)

type step struct {
	version uint64
	at      time.Time
}

type nodeKey struct {
	regionId string
	name     string
}

// record tracks the versions a node has run while continuously ready, so the bake can be checked.
func (s *subscriber) record(applied uint64, ready bool, now time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if !ready {
		s.steps = nil
		return
	}
	n := len(s.steps)
	if n > 0 && s.steps[n-1].version == applied {
		return
	}
	if n > 0 && s.steps[n-1].version > applied {
		s.steps = nil
	}
	s.steps = append(s.steps, step{version: applied, at: now})
}

// baked returns the version the node was running one bake ago, having run it or newer, ready, ever since.
func (s *subscriber) baked(now time.Time) (uint64, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()

	cut := -1
	for i, st := range s.steps {
		if now.Sub(st.at) >= bake {
			cut = i
		}
	}
	if cut < 0 {
		return 0, false
	}
	s.steps = s.steps[cut:]
	return s.steps[0].version, true
}

func (d *Distributor) watchRollout() {
	for range time.Tick(pollInterval) {
		if err := d.checkRollout(time.Now()); err != nil {
			log.WithError(err).Error("Failed to check rollout")
		}
	}
}

// checkRollout applies staff actions from rollout_state and promotes the version the canaries have baked.
func (d *Distributor) checkRollout(now time.Time) error {
	state, err := d.db.GetRolloutState()
	if err != nil {
		return err
	}

	d.mu.Lock()
	if state.IsHalted != d.halted || state.IsRolledBack != d.rolledBack {
		d.halted, d.rolledBack = state.IsHalted, state.IsRolledBack
		log.WithFields(log.Fields{"halted": d.halted, "rolled_back": d.rolledBack}).Warn("Rollout state changed")
		d.wakeLocked()
	}
	if target := min(state.PromotedVersion, d.version); target > d.promoted {
		if err := d.promoteLocked(target, "staff"); err != nil {
			d.mu.Unlock()
			return err
		}
	}
	halted := d.halted
	d.mu.Unlock()

	candidate, reason, err := d.canaryCandidate(now)
	if err != nil {
		return err
	}

	d.mu.Lock()
	defer d.mu.Unlock()
	if !halted && candidate > d.promoted {
		if err := d.promoteLocked(candidate, "canary"); err != nil {
			return err
		}
	}

	switch {
	case d.rolledBack:
		reason = "rolled back"
	case d.halted:
		reason = "halted"
	case reason == "" && d.promoted < d.version:
		reason = "canary nodes baking"
	case d.promoted == d.version:
		reason = ""
	}
	d.updateMetricsLocked()
	if reason == d.reason {
		return nil
	}
	if err := d.db.SetRolloutReason(reason); err != nil {
		return err
	}
	d.reason = reason
	fields := log.Fields{"version": d.version, "promoted_version": d.promoted}
	if reason == "" {
		log.WithFields(fields).Info("Rollout up to date")
	} else {
		log.WithFields(fields).WithField("reason", reason).Info("Rollout waiting")
	}
	return nil
}

// canaryCandidate returns the newest version every active canary node has baked, or why there is none.
// A canary node seen recently but not connected blocks promotion, because it may be crash looping.
func (d *Distributor) canaryCandidate(now time.Time) (uint64, string, error) {
	nodes, err := d.db.GetCanaryNodes(now.Add(-nodeActive))
	if err != nil {
		return 0, "", err
	}

	connected := map[nodeKey]*subscriber{}
	d.mu.RLock()
	for sub := range d.subscribers {
		if d.canary[sub.regionId] {
			connected[nodeKey{sub.regionId, sub.node}] = sub
		}
	}
	d.mu.RUnlock()

	for _, n := range nodes {
		if connected[nodeKey{n.RegionId, n.Name}] == nil {
			return 0, "canary node " + n.Name + " disconnected", nil
		}
	}
	if len(connected) == 0 {
		return 0, "no active canary nodes", nil
	}

	var candidate uint64
	first := true
	for _, sub := range connected {
		v, ok := sub.baked(now)
		if !ok {
			return 0, "", nil
		}
		if first || v < candidate {
			candidate, first = v, false
		}
	}
	return candidate, "", nil
}

// promoteLocked moves the promoted state forward to target and sends it to non-canary nodes.
func (d *Distributor) promoteLocked(target uint64, by string) error {
	if err := d.db.PromoteVersion(target); err != nil {
		return err
	}
	for _, delta := range d.history {
		if delta.Version > d.promoted && delta.Version <= target {
			applyDelta(d.promotedDomains, d.promotedCerts, delta)
		}
	}
	from := d.promoted
	d.promoted = target
	if d.snapshotVersion == 0 || d.promoted-d.snapshotVersion >= snapshotEvery {
		if err := d.saveSnapshotLocked(); err != nil {
			log.WithError(err).Error("Failed to save config snapshot")
		}
	}
	d.wakeLocked()
	d.updateMetricsLocked()
	log.WithFields(log.Fields{"from_version": from, "version": target, "by": by}).Info("Config promoted")
	return nil
}

func (d *Distributor) updateMetricsLocked() {
	metricVersion.Set(float64(d.version))
	metricPromotedVersion.Set(float64(d.promoted))
	metricVersionsWaiting.Set(float64(d.version - d.promoted))
	halted := 0.0
	if d.halted {
		halted = 1
	}
	metricRolloutHalted.Set(halted)
}
