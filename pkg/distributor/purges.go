package distributor

import (
	"cdn/pkg/snapshot/snapshotv1"
	"time"

	log "github.com/sirupsen/logrus"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const (
	purgeBatch      = 500
	purgeDoneEvery  = 10 * time.Second
	purgeActive     = 10 * time.Minute
	purgeKeep       = 30 * 24 * time.Hour
	purgePruneEvery = time.Hour
)

// watchPurges wakes agents for new purges, marks purges done and drops old ones.
func (d *Distributor) watchPurges() {
	var lastDone, lastPrune time.Time
	for range time.Tick(pollInterval) {
		_, latest, err := d.db.PurgeBounds()
		if err != nil {
			log.WithError(err).Error("Failed to read purges")
			continue
		}
		if d.purgeSeq.Swap(latest) != latest {
			d.mu.RLock()
			d.wakeLocked()
			d.mu.RUnlock()
		}

		now := time.Now()
		if now.Sub(lastDone) >= purgeDoneEvery {
			lastDone = now
			if n, err := d.db.MarkPurgesDone(now.Add(-purgeActive)); err != nil {
				log.WithError(err).Error("Failed to mark purges done")
			} else if n > 0 {
				log.WithFields(log.Fields{"purges": n}).Info("Purges done")
			}
		}
		if now.Sub(lastPrune) >= purgePruneEvery {
			lastPrune = now
			if n, err := d.db.PrunePurges(now.Add(-purgeKeep)); err != nil {
				log.WithError(err).Error("Failed to prune purges")
			} else if n > 0 {
				log.WithFields(log.Fields{"purges": n}).Info("Pruned old purges")
			}
		}
	}
}

// purgeStart returns the seq an agent continues from, and whether its edge must wipe its cache first
// because it has no record of what it applied or missed purges that are no longer stored.
func (d *Distributor) purgeStart(applied uint64) (uint64, bool, error) {
	oldest, latest, err := d.db.PurgeBounds()
	if err != nil {
		return 0, false, err
	}
	if applied == 0 && latest == 0 {
		return 0, false, nil
	}
	if applied == 0 || applied > latest || applied+1 < oldest {
		return latest, true, nil
	}
	return applied, false, nil
}

func (d *Distributor) sendPurges(stream snapshotv1.Distributor_SubscribeServer, sub *subscriber, fields log.Fields) error {
	latest := d.purgeSeq.Load()
	sent := 0
	for sub.purgeSent < latest {
		purges, err := d.db.GetPurgesAfter(sub.purgeSent, purgeBatch)
		if err != nil {
			return err
		}
		if len(purges) == 0 {
			sub.purgeSent = latest
			break
		}
		for _, p := range purges {
			update := &snapshotv1.Update{Update: &snapshotv1.Update_Purge{Purge: &snapshotv1.Purge{
				Id:       p.Id,
				Seq:      p.Seq,
				Hostname: p.Hostname,
				Urls:     p.Urls,
				At:       timestamppb.New(p.CreatedAt),
				Soft:     p.IsSoft,
			}}}
			if err := stream.Send(update); err != nil {
				return err
			}
			sub.purgeSent = p.Seq
			sent++
			metricUpdatesSent.WithLabelValues("purge").Inc()
		}
	}
	if sent > 0 {
		log.WithFields(fields).WithFields(log.Fields{"purges": sent, "seq": sub.purgeSent}).Info("Sent purges")
	}
	return nil
}
