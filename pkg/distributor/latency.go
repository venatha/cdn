package distributor

import (
	"cdn/pkg/snapshot/snapshotv1"
	"slices"
	"time"

	log "github.com/sirupsen/logrus"
)

const (
	latencyMaxAge = 3 * time.Minute
	rttMinChange  = 5 * time.Millisecond
	rttMinRatio   = 0.2
)

func (s *subscriber) setLatency(latency []*snapshotv1.Latency) {
	s.mu.Lock()
	s.latency, s.latencyAt = latency, time.Now()
	s.mu.Unlock()
}

// updateRttLocked sets each region's round trip to the others from the median of its nodes' recent reports.
// A pair only moves once it has changed by more than rttMinChange and rttMinRatio, so jitter doesn't reorder pull zones.
func (d *Distributor) updateRttLocked() {
	reported := map[string]map[string][]time.Duration{}
	cutoff := time.Now().Add(-latencyMaxAge)
	for sub := range d.subscribers {
		sub.mu.Lock()
		if sub.latencyAt.After(cutoff) {
			for _, l := range sub.latency {
				if reported[sub.regionId] == nil {
					reported[sub.regionId] = map[string][]time.Duration{}
				}
				reported[sub.regionId][l.Region] = append(reported[sub.regionId][l.Region], time.Duration(l.RttUs)*time.Microsecond)
			}
		}
		sub.mu.Unlock()
	}

	rtt := map[string]map[string]time.Duration{}
	for regionId, targets := range reported {
		rtt[regionId] = map[string]time.Duration{}
		for code, values := range targets {
			m := median(values)
			if prev, ok := d.rtt[regionId][code]; ok {
				change := (m - prev).Abs()
				if change <= rttMinChange || float64(change) <= rttMinRatio*float64(prev) {
					m = prev
				}
			}
			rtt[regionId][code] = m
		}
	}
	d.rtt = rtt
}

func median(values []time.Duration) time.Duration {
	sorted := slices.Sorted(slices.Values(values))
	return sorted[len(sorted)/2]
}

func logOrderChanges(prev, next map[string]*snapshotv1.Regions) {
	for id, list := range next {
		old, ok := prev[id]
		if !ok || slices.Equal(regionCodes(old), regionCodes(list)) {
			continue
		}
		log.WithFields(log.Fields{"region": list.Self, "previous": regionCodes(old), "order": regionCodes(list)}).Info("Pull zone order changed")
	}
}

func regionCodes(list *snapshotv1.Regions) []string {
	var out []string
	for _, r := range list.Regions {
		out = append(out, r.Code)
	}
	return out
}
