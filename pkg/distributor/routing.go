package distributor

import (
	"cdn/pkg/database"
	"cdn/pkg/snapshot/snapshotv1"
	"math"
	"sort"
	"time"

	log "github.com/sirupsen/logrus"
	"google.golang.org/protobuf/proto"
)

// regionUpdates builds each region's routing and its list of other enabled regions with unicast addresses, nearest first.
// Regions with a measured round trip sort first by it, the rest by distance, with those without coordinates last.
func regionUpdates(prefixes []string, regions []database.Region, rtt map[string]map[string]time.Duration) (map[string]*snapshotv1.Routing, map[string]*snapshotv1.Regions) {
	routing := map[string]*snapshotv1.Routing{}
	lists := map[string]*snapshotv1.Regions{}
	for _, self := range regions {
		routing[self.Id] = &snapshotv1.Routing{Prefixes: prefixes, Communities: self.BgpCommunities, Unicast: unicast(self)}

		var others []database.Region
		for _, other := range regions {
			if other.Id != self.Id && other.IsEnabled && len(unicast(other)) > 0 {
				others = append(others, other)
			}
		}
		measured := rtt[self.Id]
		sort.SliceStable(others, func(i, j int) bool {
			a, aok := measured[others[i].Code]
			b, bok := measured[others[j].Code]
			if aok != bok {
				return aok
			}
			if aok {
				return a < b
			}
			return distance(self, others[i]) < distance(self, others[j])
		})

		list := &snapshotv1.Regions{Self: self.Code}
		for _, other := range others {
			list.Regions = append(list.Regions, &snapshotv1.Region{Code: other.Code, Addrs: unicast(other)})
		}
		lists[self.Id] = list
	}
	return routing, lists
}

func unicast(r database.Region) []string {
	var addrs []string
	for _, a := range []string{r.UnicastV4, r.UnicastV6} {
		if a != "" {
			addrs = append(addrs, a)
		}
	}
	return addrs
}

// distance is the great-circle distance in km, or +Inf when either region has no coordinates.
func distance(a, b database.Region) float64 {
	if a.Latitude == nil || b.Latitude == nil {
		return math.Inf(1)
	}
	rad := math.Pi / 180
	lat1, lat2 := *a.Latitude*rad, *b.Latitude*rad
	dLat, dLon := lat2-lat1, (*b.Longitude-*a.Longitude)*rad
	h := math.Pow(math.Sin(dLat/2), 2) + math.Cos(lat1)*math.Cos(lat2)*math.Pow(math.Sin(dLon/2), 2)
	return 2 * 6371 * math.Asin(math.Sqrt(h))
}

// sendRouting sends the region's routing and region list when they differ from what this agent last received.
// Nothing is sent until they have been loaded, so a failed load never makes edges withdraw.
func (d *Distributor) sendRouting(stream snapshotv1.Distributor_SubscribeServer, sub *subscriber, fields log.Fields) error {
	d.mu.RLock()
	routing, regions := d.routing[sub.regionId], d.regions[sub.regionId]
	d.mu.RUnlock()

	if routing != nil && !proto.Equal(routing, sub.routingSent) {
		if err := stream.Send(&snapshotv1.Update{Update: &snapshotv1.Update_Routing{Routing: routing}}); err != nil {
			return err
		}
		sub.routingSent = routing
		metricUpdatesSent.WithLabelValues("routing").Inc()
		log.WithFields(fields).WithFields(log.Fields{"prefixes": len(routing.Prefixes), "communities": len(routing.Communities), "unicast": len(routing.Unicast)}).Info("Sent routing")
	}

	if regions != nil && !proto.Equal(regions, sub.regionsSent) {
		if err := stream.Send(&snapshotv1.Update{Update: &snapshotv1.Update_Regions{Regions: regions}}); err != nil {
			return err
		}
		sub.regionsSent = regions
		metricUpdatesSent.WithLabelValues("regions").Inc()
		log.WithFields(fields).WithFields(log.Fields{"regions": len(regions.Regions)}).Info("Sent regions")
	}
	return nil
}
