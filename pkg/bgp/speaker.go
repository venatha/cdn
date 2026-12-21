package bgp

import (
	"cdn/pkg/config"
	"cdn/pkg/snapshot/snapshotv1"
	"context"
	"fmt"
	"log/slog"
	"net/netip"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	api "github.com/osrg/gobgp/v4/api"
	"github.com/osrg/gobgp/v4/pkg/apiutil"
	"github.com/osrg/gobgp/v4/pkg/packet/bgp"
	"github.com/osrg/gobgp/v4/pkg/server"
	log "github.com/sirupsen/logrus"
)

// Speaker announces the anycast prefixes to the PoP routers and keeps a local route for each on this node.
type Speaker struct {
	cfg config.Bgp
	srv *server.BgpServer

	mu          sync.Mutex
	started     bool
	badRouterId string
	badLogged   bool
	prefixes    []string
	communities []string
	routes      []string
}

func New(cfg config.Bgp) *Speaker {
	level := &slog.LevelVar{}
	level.Set(slog.LevelWarn)
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: level}))
	return &Speaker{cfg: cfg, srv: server.NewBgpServer(server.LoggerOption(logger, level))}
}

// Apply announces routing's prefixes with its communities when announce is set and withdraws them otherwise.
// Local routes follow the prefix list whether or not they are announced, so drained connections keep working.
func (s *Speaker) Apply(routerId string, routing *snapshotv1.Routing, announce bool, reason string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if routing != nil {
		s.syncRoutesLocked(routing.Prefixes)
	}

	var prefixes, communities []string
	if announce && routing != nil {
		prefixes, communities = routing.Prefixes, routing.Communities
	}
	if slices.Equal(prefixes, s.prefixes) && slices.Equal(communities, s.communities) {
		return
	}
	if len(prefixes) > 0 && !s.startLocked(routerId) {
		return
	}

	for _, p := range s.prefixes {
		if slices.Contains(prefixes, p) {
			continue
		}
		if err := s.withdraw(p); err != nil {
			log.WithFields(log.Fields{"prefix": p}).WithError(err).Error("Failed to withdraw prefix")
		}
	}
	for _, p := range prefixes {
		if slices.Contains(s.prefixes, p) && slices.Equal(communities, s.communities) {
			continue
		}
		if err := s.announce(p, communities); err != nil {
			log.WithFields(log.Fields{"prefix": p}).WithError(err).Error("Failed to announce prefix")
		}
	}

	if len(prefixes) == 0 {
		metricWithdrawals.WithLabelValues(reason).Inc()
		log.WithFields(log.Fields{"reason": reason, "prefixes": len(s.prefixes)}).Warn("Routes withdrawn")
	} else {
		log.WithFields(log.Fields{"prefixes": strings.Join(prefixes, ","), "communities": strings.Join(communities, ",")}).Info("Routes announced")
	}
	s.prefixes, s.communities = prefixes, communities
	metricAnnounced.Set(float64(len(prefixes)))
}

// Stop closes the BGP sessions, which makes the routers drop anything still announced.
func (s *Speaker) Stop() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.started {
		return
	}
	if err := s.srv.StopBgp(context.Background(), &api.StopBgpRequest{}); err != nil {
		log.WithError(err).Error("Failed to stop BGP")
	}
	s.started = false
}

func (s *Speaker) startLocked(routerId string) bool {
	if s.started {
		return true
	}
	if s.cfg.RouterId != "" {
		routerId = s.cfg.RouterId
	}
	if addr, err := netip.ParseAddr(routerId); err != nil || !addr.Is4() {
		if !s.badLogged || s.badRouterId != routerId {
			log.WithFields(log.Fields{"router_id": routerId}).Error("BGP needs an IPv4 router_id, set bgp.router_id or an IPv4 peer_network on the edge")
		}
		s.badRouterId, s.badLogged = routerId, true
		return false
	}

	go s.srv.Serve()
	ctx := context.Background()
	err := s.srv.StartBgp(ctx, &api.StartBgpRequest{Global: &api.Global{Asn: s.cfg.LocalAs, RouterId: routerId, ListenPort: -1}})
	if err != nil {
		log.WithError(err).Error("Failed to start BGP")
		return false
	}
	err = s.srv.WatchEvent(ctx, server.WatchEventMessageCallbacks{OnPeerUpdate: onPeerUpdate}, server.WatchPeer())
	if err != nil {
		log.WithError(err).Error("Failed to watch BGP peers")
	}

	for _, n := range s.cfg.Neighbors {
		peer := &api.Peer{Conf: &api.PeerConf{NeighborAddress: n.Address, PeerAsn: n.PeerAs, AuthPassword: n.Password}}
		if err := s.srv.AddPeer(ctx, &api.AddPeerRequest{Peer: peer}); err != nil {
			log.WithFields(log.Fields{"neighbor": n.Address}).WithError(err).Error("Failed to add BGP neighbor")
		}
		metricSessionUp.WithLabelValues(n.Address).Set(0)
	}
	s.started = true
	log.WithFields(log.Fields{"local_as": s.cfg.LocalAs, "router_id": routerId, "neighbors": len(s.cfg.Neighbors)}).Info("BGP started")
	return true
}

func onPeerUpdate(e *apiutil.WatchEventMessage_PeerEvent, _ time.Time) {
	if e.Type != apiutil.PEER_EVENT_STATE {
		return
	}
	addr := e.Peer.State.NeighborAddress.String()
	up := e.Peer.State.SessionState == bgp.BGP_FSM_ESTABLISHED
	if up {
		metricSessionUp.WithLabelValues(addr).Set(1)
		log.WithFields(log.Fields{"neighbor": addr}).Info("BGP session established")
		return
	}
	metricSessionUp.WithLabelValues(addr).Set(0)
	log.WithFields(log.Fields{"neighbor": addr, "state": e.Peer.State.SessionState.String()}).Info("BGP session not established")
}

func (s *Speaker) announce(prefix string, communities []string) error {
	p, err := path(prefix, communities)
	if err != nil {
		return err
	}
	_, err = s.srv.AddPath(apiutil.AddPathRequest{Paths: []*apiutil.Path{p}})
	return err
}

func (s *Speaker) withdraw(prefix string) error {
	p, err := path(prefix, nil)
	if err != nil {
		return err
	}
	return s.srv.DeletePath(apiutil.DeletePathRequest{Paths: []*apiutil.Path{p}})
}

// path builds a route for prefix. The unspecified next hop makes GoBGP use the session's own address.
func path(prefix string, communities []string) (*apiutil.Path, error) {
	pfx, err := netip.ParsePrefix(prefix)
	if err != nil {
		return nil, err
	}
	nlri, err := bgp.NewIPAddrPrefix(pfx)
	if err != nil {
		return nil, err
	}

	family, nexthop := bgp.RF_IPv4_UC, netip.IPv4Unspecified()
	if pfx.Addr().Is6() {
		family, nexthop = bgp.RF_IPv6_UC, netip.IPv6Unspecified()
	}
	attrs := []bgp.PathAttributeInterface{bgp.NewPathAttributeOrigin(bgp.BGP_ORIGIN_ATTR_TYPE_IGP)}
	if family == bgp.RF_IPv4_UC {
		nh, err := bgp.NewPathAttributeNextHop(nexthop)
		if err != nil {
			return nil, err
		}
		attrs = append(attrs, nh)
	} else {
		mp, err := bgp.NewPathAttributeMpReachNLRI(family, []bgp.PathNLRI{{NLRI: nlri}}, nexthop)
		if err != nil {
			return nil, err
		}
		attrs = append(attrs, mp)
	}

	var standard []uint32
	var large []*bgp.LargeCommunity
	for _, c := range communities {
		parts := strings.Split(c, ":")
		switch len(parts) {
		case 2:
			high, err1 := strconv.ParseUint(parts[0], 10, 16)
			low, err2 := strconv.ParseUint(parts[1], 10, 16)
			if err1 != nil || err2 != nil {
				return nil, fmt.Errorf("invalid community %q", c)
			}
			standard = append(standard, uint32(high<<16|low))
		case 3:
			lc, err := bgp.ParseLargeCommunity(c)
			if err != nil {
				return nil, err
			}
			large = append(large, lc)
		default:
			return nil, fmt.Errorf("invalid community %q", c)
		}
	}
	if len(standard) > 0 {
		attrs = append(attrs, bgp.NewPathAttributeCommunities(standard))
	}
	if len(large) > 0 {
		attrs = append(attrs, bgp.NewPathAttributeLargeCommunities(large))
	}
	return &apiutil.Path{Family: family, Nlri: nlri, Attrs: attrs}, nil
}
