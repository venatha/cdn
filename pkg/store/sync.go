package store

import (
	"cdn/pkg/snapshot/snapshotv1"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"maps"
	"net"
	"os"
	"path/filepath"
	"time"

	log "github.com/sirupsen/logrus"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
)

func (s *Store) serve() {
	if err := os.MkdirAll(filepath.Dir(s.socketPath), 0o755); err != nil {
		log.WithFields(log.Fields{"path": s.socketPath}).WithError(err).Fatal("Failed to create socket directory")
	}
	if err := os.Remove(s.socketPath); err != nil && !errors.Is(err, os.ErrNotExist) {
		log.WithFields(log.Fields{"path": s.socketPath}).WithError(err).Fatal("Failed to remove old socket")
	}

	lis, err := net.Listen("unix", s.socketPath)
	if err != nil {
		log.WithFields(log.Fields{"path": s.socketPath}).WithError(err).Fatal("Failed to listen on agent socket")
	}

	srv := grpc.NewServer(grpc.MaxRecvMsgSize(snapshotv1.MaxMessageBytes))
	snapshotv1.RegisterEdgeServer(srv, s)

	log.WithFields(log.Fields{"path": s.socketPath}).Info("Agent socket listening")
	if err := srv.Serve(lis); err != nil {
		log.WithError(err).Fatal("Agent socket failed")
	}
}

const statusEvery = 30 * time.Second

func (s *Store) Sync(stream snapshotv1.Edge_SyncServer) error {
	log.Info("Agent connected")
	if err := stream.Send(s.status(nil)); err != nil {
		return err
	}

	ticker := time.NewTicker(statusEvery)
	defer ticker.Stop()

	updates := make(chan *snapshotv1.Update)
	errc := make(chan error, 1)
	go func() {
		for {
			u, err := stream.Recv()
			if err != nil {
				errc <- err
				return
			}
			select {
			case updates <- u:
			case <-stream.Context().Done():
				return
			}
		}
	}()

	for {
		var u *snapshotv1.Update
		select {
		case err := <-errc:
			if errors.Is(err, io.EOF) {
				return nil
			}
			log.WithError(err).Warn("Agent disconnected")
			return err
		case <-s.changed:
			if err := stream.Send(s.status(nil)); err != nil {
				return err
			}
			continue
		case <-ticker.C:
			if err := stream.Send(s.status(nil)); err != nil {
				return err
			}
			continue
		case u = <-updates:
		}

		var applyErr error
		switch v := u.Update.(type) {
		case *snapshotv1.Update_Members:
			if s.OnMembers != nil {
				s.OnMembers(v.Members)
			}
			continue
		case *snapshotv1.Update_Routing:
			s.saveRouting(v.Routing)
			log.WithFields(log.Fields{"prefixes": len(v.Routing.Prefixes), "communities": len(v.Routing.Communities), "unicast": len(v.Routing.Unicast)}).Info("Routing updated")
		case *snapshotv1.Update_Regions:
			s.saveRegions(v.Regions)
			continue
		case *snapshotv1.Update_Mesh:
			s.applyMesh(v.Mesh)
		case *snapshotv1.Update_Purge:
			s.applyPurge(v.Purge)
		case *snapshotv1.Update_PurgeReset:
			s.resetPurges(v.PurgeReset)
		case *snapshotv1.Update_Snapshot:
			applyErr = s.applySnapshot(v.Snapshot)
		case *snapshotv1.Update_Delta:
			applyErr = s.applyDelta(v.Delta)
		}

		if err := stream.Send(s.status(applyErr)); err != nil {
			return err
		}
	}
}

func (s *Store) status(err error) *snapshotv1.Status {
	s.mu.Lock()
	defer s.mu.Unlock()

	st := &snapshotv1.Status{
		AppliedVersion: s.version,
		AppliedPurge:   s.appliedPurge,
		Ready:          ready.Load() && !draining.Load(),
		PeerAddr:       s.PeerAddr,
		Routing:        s.routing,
		Csr:            s.Mesh.Csr(),
		MeshReady:      s.Mesh.Ready(),
	}
	if s.Latency != nil {
		st.Latency = s.Latency()
	}
	if err != nil {
		st.Error = err.Error()
	}
	return st
}

func (s *Store) applySnapshot(snap *snapshotv1.Snapshot) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.applySnapshotLocked(snap, "snapshot")
}

func (s *Store) applySnapshotLocked(snap *snapshotv1.Snapshot, kind string) error {
	start := time.Now()
	old := GetRuntime()

	domains := make(map[string]*snapshotv1.Domain, len(snap.Domains))
	sites := make(map[string]*Site, len(snap.Domains))
	for _, d := range snap.Domains {
		domains[d.Hostname] = d
		if prev, ok := s.domains[d.Hostname]; ok && proto.Equal(prev, d) && old.Domains[d.Hostname] != nil {
			sites[d.Hostname] = old.Domains[d.Hostname]
			continue
		}
		site, err := buildSite(domainConfig(d))
		if err != nil {
			return s.reject(snap.Version, kind, fmt.Errorf("domain %s: %w", d.Hostname, err))
		}
		sites[d.Hostname] = site
	}

	certs := make(map[string]*snapshotv1.Certificate, len(snap.Certificates))
	tlsCerts := make(map[string]*tls.Certificate, len(snap.Certificates))
	for _, c := range snap.Certificates {
		certs[c.Hostname] = c
		if prev, ok := s.certs[c.Hostname]; ok && proto.Equal(prev, c) && old.Certs[c.Hostname] != nil {
			tlsCerts[c.Hostname] = old.Certs[c.Hostname]
			continue
		}
		cert, err := tls.X509KeyPair(c.CertPem, c.KeyPem)
		if err != nil {
			return s.reject(snap.Version, kind, fmt.Errorf("certificate %s: %w", c.Hostname, err))
		}
		tlsCerts[c.Hostname] = &cert
	}

	s.commitLocked(snap.Version, kind, domains, certs, sites, tlsCerts, start)
	return nil
}

func (s *Store) applyDelta(d *snapshotv1.Delta) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	start := time.Now()
	if d.FromVersion != s.version {
		return s.reject(d.Version, "delta", fmt.Errorf("delta is from version %d, applied version is %d", d.FromVersion, s.version))
	}

	old := GetRuntime()
	domains, sites := maps.Clone(s.domains), maps.Clone(old.Domains)
	certs, tlsCerts := maps.Clone(s.certs), maps.Clone(old.Certs)

	for _, host := range d.DeletedDomains {
		delete(domains, host)
		delete(sites, host)
	}
	for _, dom := range d.UpsertedDomains {
		site, err := buildSite(domainConfig(dom))
		if err != nil {
			return s.reject(d.Version, "delta", fmt.Errorf("domain %s: %w", dom.Hostname, err))
		}
		domains[dom.Hostname] = dom
		sites[dom.Hostname] = site
	}

	for _, host := range d.DeletedCertificates {
		delete(certs, host)
		delete(tlsCerts, host)
	}
	for _, c := range d.UpsertedCertificates {
		cert, err := tls.X509KeyPair(c.CertPem, c.KeyPem)
		if err != nil {
			return s.reject(d.Version, "delta", fmt.Errorf("certificate %s: %w", c.Hostname, err))
		}
		certs[c.Hostname] = c
		tlsCerts[c.Hostname] = &cert
	}

	s.commitLocked(d.Version, "delta", domains, certs, sites, tlsCerts, start)
	return nil
}

func (s *Store) commitLocked(version uint64, kind string, domains map[string]*snapshotv1.Domain, certs map[string]*snapshotv1.Certificate, sites map[string]*Site, tlsCerts map[string]*tls.Certificate, start time.Time) {
	SetRuntime(&Runtime{Domains: sites, Certs: tlsCerts})
	s.version, s.domains, s.certs, s.dirty = version, domains, certs, true
	ready.Store(true)

	metricConfigReloads.WithLabelValues("applied").Inc()
	metricConfigVersion.Set(float64(version))
	metricConfigDomains.Set(float64(len(sites)))
	metricConfigLastReload.SetToCurrentTime()

	log.WithFields(log.Fields{
		"version":      version,
		"kind":         kind,
		"domains":      len(sites),
		"certificates": len(tlsCerts),
		"duration_ms":  time.Since(start).Milliseconds(),
	}).Info("Config applied")
}

func (s *Store) reject(version uint64, kind string, err error) error {
	metricConfigReloads.WithLabelValues("error").Inc()
	log.WithFields(log.Fields{
		"version":         version,
		"kind":            kind,
		"applied_version": s.version,
	}).WithError(err).Error("Config rejected")
	return err
}

// applyPurge applies purges in seq order; replays of ones already applied are skipped.
func (s *Store) applyPurge(p *snapshotv1.Purge) {
	if p.Seq <= s.purgeSeq() {
		metricPurges.WithLabelValues("duplicate").Inc()
		return
	}

	site, ok := GetRuntime().Domains[p.Hostname]
	if ok {
		at := time.Now()
		if p.At != nil {
			at = p.At.AsTime()
		}
		if s.OnPurge != nil {
			s.OnPurge(site, Purge{Domain: p.Hostname, Urls: p.Urls, At: at, Soft: p.Soft})
		}
		metricPurges.WithLabelValues("applied").Inc()
	} else {
		log.WithFields(log.Fields{"id": p.Id, "domain": p.Hostname}).Warn("Purge for unknown domain")
		metricPurges.WithLabelValues("unknown_domain").Inc()
	}
	s.savePurge(p.Seq)
}

// resetPurges drops the whole cache because purges were missed, then continues from r.Seq.
func (s *Store) resetPurges(r *snapshotv1.PurgeReset) {
	if s.OnWipe != nil {
		s.OnWipe()
	}
	s.savePurge(r.Seq)
	metricPurges.WithLabelValues("reset").Inc()
	log.WithFields(log.Fields{"seq": r.Seq}).Warn("Purges missed, cache wiped")
}

func (s *Store) purgeSeq() uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.appliedPurge
}

func domainConfig(d *snapshotv1.Domain) DomainConfig {
	c := d.GetCache()
	cfg := DomainConfig{
		Domain:           d.Hostname,
		Regions:          d.Regions,
		Origin:           d.GetOrigin().GetUrl(),
		OriginHostHeader: d.GetOrigin().GetHostHeader(),
		OriginSkipVerify: d.GetOrigin().GetSkipVerify(),
		Cache: CacheConfig{
			Enabled:    c.GetEnabled(),
			Extensions: c.GetExtensions(),
			DefaultTTL: int(c.GetDefaultTtl()),
			Generation: c.GetGeneration(),
			MaxBytes:   c.GetMaxBytes(),
		},
	}
	if c != nil && c.StaleIfError != nil {
		v := int(c.GetStaleIfError())
		cfg.Cache.StaleIfError = &v
	}
	if c != nil && c.StaleWhileRevalidate != nil {
		v := int(c.GetStaleWhileRevalidate())
		cfg.Cache.StaleWhileRevalidate = &v
	}
	for _, r := range d.Rules {
		cfg.Filters = append(cfg.Filters, FilterConfig{Name: r.Name, Enabled: r.Enabled, Config: r.GetConfig().AsMap()})
	}
	return cfg
}
