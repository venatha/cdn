package distributor

import (
	"cdn/pkg/snapshot/snapshotv1"
	"slices"
	"strings"
	"time"

	log "github.com/sirupsen/logrus"
)

// membersGrace gives agents time to reconnect after a restart before edges are sent a ring missing most nodes.
const membersGrace = 15 * time.Second

// setMember records the node's peer address and readiness, returning whether either changed.
func (s *subscriber) setMember(addr string, ready bool) bool {
	s.mu.Lock()
	defer s.mu.Unlock()

	changed := s.peerAddr != addr || s.ready != ready
	s.peerAddr, s.ready = addr, ready
	return changed
}

func (s *subscriber) member() (*snapshotv1.Member, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return &snapshotv1.Member{Name: s.node, Addr: s.peerAddr}, s.ready && s.peerAddr != ""
}

func (d *Distributor) wakeRegion(regionId string) {
	d.mu.RLock()
	defer d.mu.RUnlock()
	for sub := range d.subscribers {
		if sub.regionId != regionId {
			continue
		}
		select {
		case sub.wake <- struct{}{}:
		default:
		}
	}
}

func (d *Distributor) members(regionId string) []*snapshotv1.Member {
	d.mu.RLock()
	defer d.mu.RUnlock()

	byName := map[string]*snapshotv1.Member{}
	for sub := range d.subscribers {
		if sub.regionId != regionId {
			continue
		}
		if m, ok := sub.member(); ok {
			byName[m.Name] = m
		}
	}

	members := make([]*snapshotv1.Member, 0, len(byName))
	for _, m := range byName {
		members = append(members, m)
	}
	slices.SortFunc(members, func(a, b *snapshotv1.Member) int { return strings.Compare(a.Name, b.Name) })
	return members
}

// sendMembers sends the region's ready nodes when they differ from what this agent last received.
func (d *Distributor) sendMembers(stream snapshotv1.Distributor_SubscribeServer, sub *subscriber, fields log.Fields) error {
	if time.Since(d.started) < membersGrace {
		return nil
	}

	members := d.members(sub.regionId)
	var b strings.Builder
	for _, m := range members {
		b.WriteString(m.Name + "=" + m.Addr + ",")
	}
	if b.String() == sub.membersSent {
		return nil
	}

	update := &snapshotv1.Update{Update: &snapshotv1.Update_Members{Members: &snapshotv1.Members{Self: sub.node, Members: members}}}
	if err := stream.Send(update); err != nil {
		return err
	}
	sub.membersSent = b.String()
	metricUpdatesSent.WithLabelValues("members").Inc()
	log.WithFields(fields).WithFields(log.Fields{"members": len(members)}).Info("Sent members")
	return nil
}
