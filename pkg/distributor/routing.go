package distributor

import (
	"cdn/pkg/snapshot/snapshotv1"
	"strings"

	log "github.com/sirupsen/logrus"
)

// sendRouting sends the anycast prefixes and the region's communities when they differ from what this agent last received.
// Nothing is sent until routing has been loaded, so a failed load never makes edges withdraw.
func (d *Distributor) sendRouting(stream snapshotv1.Distributor_SubscribeServer, sub *subscriber, fields log.Fields) error {
	d.mu.RLock()
	loaded := d.communities != nil
	routing := &snapshotv1.Routing{Prefixes: d.prefixes, Communities: d.communities[sub.regionId]}
	d.mu.RUnlock()
	if !loaded {
		return nil
	}

	sig := strings.Join(routing.Prefixes, ",") + "|" + strings.Join(routing.Communities, ",")
	if sig == sub.routingSent {
		return nil
	}
	if err := stream.Send(&snapshotv1.Update{Update: &snapshotv1.Update_Routing{Routing: routing}}); err != nil {
		return err
	}
	sub.routingSent = sig
	metricUpdatesSent.WithLabelValues("routing").Inc()
	log.WithFields(fields).WithFields(log.Fields{"prefixes": len(routing.Prefixes), "communities": len(routing.Communities)}).Info("Sent routing")
	return nil
}
