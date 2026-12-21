package bgp

import (
	"net"
	"slices"

	log "github.com/sirupsen/logrus"
	"github.com/vishvananda/netlink"
)

// Linux values for RT_TABLE_LOCAL, RTN_LOCAL and RT_SCOPE_HOST.
const (
	tableLocal = 255
	typeLocal  = 2
	scopeHost  = 254
)

// syncRoutesLocked keeps a local route on lo for each prefix (ip route add local <prefix> dev lo table local),
// so this node accepts traffic for every address in it.
func (s *Speaker) syncRoutesLocked(prefixes []string) {
	if slices.Equal(prefixes, s.routes) {
		return
	}
	for _, p := range s.routes {
		if slices.Contains(prefixes, p) {
			continue
		}
		if err := localRoute(p, netlink.RouteDel); err != nil {
			log.WithFields(log.Fields{"prefix": p}).WithError(err).Error("Failed to remove local route")
			continue
		}
		log.WithFields(log.Fields{"prefix": p}).Info("Local route removed")
	}

	var routes []string
	for _, p := range prefixes {
		if err := localRoute(p, netlink.RouteReplace); err != nil {
			log.WithFields(log.Fields{"prefix": p}).WithError(err).Error("Failed to add local route")
			continue
		}
		if !slices.Contains(s.routes, p) {
			log.WithFields(log.Fields{"prefix": p}).Info("Local route added")
		}
		routes = append(routes, p)
	}
	s.routes = routes
}

func localRoute(prefix string, apply func(*netlink.Route) error) error {
	_, dst, err := net.ParseCIDR(prefix)
	if err != nil {
		return err
	}
	lo, err := netlink.LinkByName("lo")
	if err != nil {
		return err
	}
	return apply(&netlink.Route{
		LinkIndex: lo.Attrs().Index,
		Dst:       dst,
		Table:     tableLocal,
		Type:      typeLocal,
		Scope:     scopeHost,
	})
}
