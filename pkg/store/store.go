package store

import (
	"cdn/pkg/config"
	"cdn/pkg/filters"
	"cdn/pkg/mesh"
	"cdn/pkg/netguard"
	"cdn/pkg/snapshot/snapshotv1"
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httputil"
	"net/url"
	"path/filepath"
	"sync"

	"github.com/fernet/fernet-go"
	log "github.com/sirupsen/logrus"
)

var (
	transport         = newTransport(false)
	insecureTransport = newTransport(true)
)

type Store struct {
	socketPath  string
	statePath   string
	purgePath   string
	routingPath string
	meshPath    string
	regionsPath string
	keys        []*fernet.Key

	mu           sync.Mutex
	version      uint64
	appliedPurge uint64
	routing      *snapshotv1.Routing
	domains      map[string]*snapshotv1.Domain
	certs        map[string]*snapshotv1.Certificate
	dirty        bool
	changed      chan struct{}

	PeerAddr  string
	Mesh      *mesh.Node
	OnPurge   func(site *Site, p Purge)
	OnWipe    func()
	OnMembers func(m *snapshotv1.Members)
	OnRegions func(r *snapshotv1.Regions)
	Latency   func() []*snapshotv1.Latency

	snapshotv1.UnimplementedEdgeServer
}

func NewStore(cfg config.Edge) *Store {
	s := &Store{
		socketPath:  cfg.SocketPath,
		purgePath:   filepath.Join(cfg.StateDir, "purge"),
		routingPath: filepath.Join(cfg.StateDir, "routing.pb"),
		meshPath:    filepath.Join(cfg.StateDir, "mesh.json"),
		regionsPath: filepath.Join(cfg.StateDir, "regions.pb"),
		Mesh:        mesh.NewNode(),
		domains:     map[string]*snapshotv1.Domain{},
		certs:       map[string]*snapshotv1.Certificate{},
		changed:     make(chan struct{}, 1),
	}

	if cfg.EncryptionKey == "" {
		log.Warn("No encryption_key set, last-known-good snapshot disabled")
		return s
	}
	keys, err := fernet.DecodeKeys(cfg.EncryptionKey)
	if err != nil {
		log.WithError(err).Fatal("Invalid encryption_key")
	}
	s.keys = keys
	s.statePath = filepath.Join(cfg.StateDir, "snapshot.pb")
	return s
}

// Drain marks the edge as not ready and tells the agent, so other nodes stop forwarding to it.
func (s *Store) Drain() {
	draining.Store(true)
	s.notify()
}

// notify sends the agent a fresh status.
func (s *Store) notify() {
	select {
	case s.changed <- struct{}{}:
	default:
	}
}

func (s *Store) Start() {
	s.loadPurge()
	s.loadRouting()
	s.loadRegions()
	s.loadMesh()
	s.loadState()
	go s.saveLoop()
	go s.Mesh.Watch(s.notify)
	go s.serve()
}

func buildSite(cfg DomainConfig) (*Site, error) {
	target, err := url.Parse(cfg.Origin)
	if err != nil {
		return nil, err
	}
	if target.Scheme != "http" && target.Scheme != "https" {
		return nil, fmt.Errorf("origin %q must be http or https", cfg.Origin)
	}

	phased := make([][]any, filters.PhaseCount)
	for _, fc := range cfg.Filters {
		if !fc.Enabled {
			continue
		}

		raw, phase, err := filters.Create(fc.Name, fc.Config)
		if err != nil {
			return nil, fmt.Errorf("filter %s: %w", fc.Name, err)
		}
		phased[phase] = append(phased[phase], raw)
	}

	var reqFilters []filters.RequestFilter
	var respFilters []filters.ResponseFilter
	logFilters := []filters.ResponseFilter{&filters.LoggingFilter{}}

	for phase, list := range phased {
		for _, raw := range list {
			if f, ok := raw.(filters.RequestFilter); ok {
				reqFilters = append(reqFilters, f)
			}
			if f, ok := raw.(filters.ResponseFilter); ok {
				if filters.Phase(phase) == filters.PhaseLog {
					logFilters = append(logFilters, f)
				} else {
					respFilters = append(respFilters, f)
				}
			}
		}
	}

	proxy := httputil.NewSingleHostReverseProxy(target)
	proxy.Transport = transport
	if cfg.OriginSkipVerify {
		proxy.Transport = insecureTransport
	}
	director := proxy.Director
	proxy.Director = func(r *http.Request) {
		director(r)
		r.Header.Add("CDN-Loop", cdnId)
		if cfg.OriginHostHeader != "" {
			r.Host = cfg.OriginHostHeader
		}
	}
	proxy.ModifyResponse = func(resp *http.Response) error {
		resp.Body = &countingBody{ReadCloser: resp.Body, domain: cfg.Domain}
		return nil
	}
	proxy.ErrorHandler = func(w http.ResponseWriter, r *http.Request, err error) {
		fields := log.Fields{
			"domain":     cfg.Domain,
			"request_id": r.Header.Get("X-Request-Id"),
		}
		switch {
		case errors.Is(err, netguard.ErrBlocked):
			log.WithFields(fields).WithError(err).Warn("Origin address not allowed")
			metricOriginErrors.WithLabelValues(cfg.Domain).Inc()
		case !errors.Is(err, context.Canceled):
			log.WithFields(fields).WithError(err).Error("Origin request failed")
			metricOriginErrors.WithLabelValues(cfg.Domain).Inc()
		}
		w.WriteHeader(http.StatusBadGateway)
	}

	return &Site{
		Config:      cfg,
		Origin:      target,
		Proxy:       proxy,
		ReqFilters:  reqFilters,
		RespFilters: respFilters,
		LogFilters:  logFilters,
	}, nil
}
