package distributor

import (
	"bytes"
	"cdn/pkg/database"
	"cdn/pkg/mesh"
	"cdn/pkg/snapshot/snapshotv1"
	"crypto/tls"
	"maps"
	"os"
	"slices"
	"time"

	"github.com/fernet/fernet-go"
	log "github.com/sirupsen/logrus"
	"google.golang.org/protobuf/proto"
)

const defaultCertName = "default"

func (d *Distributor) compile() error {
	start := time.Now()
	data, err := d.db.LoadConfig()
	if err != nil {
		return err
	}

	domains := map[string]*snapshotv1.Domain{}
	hostnames := map[string]string{}
	for _, dom := range data.Domains {
		domains[dom.Hostname] = domainFor(dom, data.RegionCodes[dom.Id])
		hostnames[dom.Id] = dom.Hostname
	}

	certs := map[string]*snapshotv1.Certificate{}
	for _, c := range data.Certificates {
		hostname, ok := hostnames[c.DomainId]
		if !ok {
			continue
		}
		key := fernet.VerifyAndDecrypt([]byte(c.KeyEncrypted), 0, d.keys)
		if key == nil {
			log.WithFields(log.Fields{"domain": hostname}).Error("Failed to decrypt certificate key")
			continue
		}
		certs[hostname] = &snapshotv1.Certificate{Hostname: hostname, CertPem: []byte(c.CertPem), KeyPem: key}
	}
	if cert := d.loadDefaultCert(); cert != nil {
		certs[defaultCertName] = cert
	}
	ca := d.loadCA()

	d.mu.Lock()
	defer d.mu.Unlock()

	if !maps.Equal(d.canary, data.CanaryRegions) {
		d.canary = data.CanaryRegions
		d.wakeLocked()
	}
	if ca != nil && (d.ca == nil || !bytes.Equal(ca.Bundle(), d.ca.Bundle())) {
		d.ca = ca
		d.wakeLocked()
	}
	d.updateRttLocked()
	routing, regions := regionUpdates(data.Prefixes, data.Regions, d.rtt)
	if !maps.EqualFunc(d.routing, routing, protoEqual) || !maps.EqualFunc(d.regions, regions, protoEqual) {
		logOrderChanges(d.regions, regions)
		d.routing, d.regions = routing, regions
		d.wakeLocked()
	}

	delta := diff(d.domains, domains, d.certs, certs)
	if empty(delta) {
		d.setPurgeAllVersion(data.PurgeAllIds)
		metricCompileDuration.Observe(time.Since(start).Seconds())
		return nil
	}
	delta.FromVersion = d.version
	delta.Version = d.version + 1

	if err := d.persistLocked(delta); err != nil {
		return err
	}
	d.version = delta.Version
	d.domains = domains
	d.certs = certs
	d.addHistoryLocked(delta)
	d.wakeLocked()
	d.setPurgeAllVersion(data.PurgeAllIds)

	metricCompileDuration.Observe(time.Since(start).Seconds())
	metricVersions.Inc()
	d.updateMetricsLocked()
	log.WithFields(log.Fields{
		"version":               delta.Version,
		"domains":               len(domains),
		"upserted_domains":      len(delta.UpsertedDomains),
		"deleted_domains":       len(delta.DeletedDomains),
		"upserted_certificates": len(delta.UpsertedCertificates),
		"deleted_certificates":  len(delta.DeletedCertificates),
		"duration_ms":           time.Since(start).Milliseconds(),
	}).Info("Config version created")
	return nil
}

func protoEqual[T proto.Message](a, b T) bool {
	return proto.Equal(a, b)
}

// setPurgeAllVersion records the version carrying these purge-alls. If it fails, a later compile records a later version.
func (d *Distributor) setPurgeAllVersion(ids []string) {
	if len(ids) == 0 {
		return
	}
	if err := d.db.SetPurgeAllVersion(ids, d.version); err != nil {
		log.WithFields(log.Fields{"version": d.version}).WithError(err).Error("Failed to record purge-all version")
	}
}

// loadDefaultCert reads the platform certificate files, keeping the previous one if they are unreadable.
func (d *Distributor) loadDefaultCert() *snapshotv1.Certificate {
	if d.cfg.DefaultCertFile == "" {
		return nil
	}
	certPem, err := os.ReadFile(d.cfg.DefaultCertFile)
	if err == nil {
		var keyPem []byte
		keyPem, err = os.ReadFile(d.cfg.DefaultKeyFile)
		if err == nil {
			if _, err = tls.X509KeyPair(certPem, keyPem); err == nil {
				d.defaultCert = &snapshotv1.Certificate{Hostname: defaultCertName, CertPem: certPem, KeyPem: keyPem}
			}
		}
	}
	if err != nil {
		log.WithFields(log.Fields{
			"cert_file": d.cfg.DefaultCertFile,
			"key_file":  d.cfg.DefaultKeyFile,
		}).WithError(err).Error("Failed to load default certificate")
	}
	return d.defaultCert
}

// loadCA reads the mesh CA files, keeping the previous CA if they are unreadable.
func (d *Distributor) loadCA() *mesh.CA {
	if d.cfg.CaCertFile == "" {
		return nil
	}
	ca, err := mesh.LoadCA(d.cfg.CaCertFile, d.cfg.CaKeyFile)
	if err != nil {
		log.WithFields(log.Fields{"cert_file": d.cfg.CaCertFile, "key_file": d.cfg.CaKeyFile}).WithError(err).Error("Failed to load mesh CA")
		return nil
	}
	return ca
}

func domainFor(dom database.Domain, regions []string) *snapshotv1.Domain {
	cache := &snapshotv1.Cache{
		Enabled:    dom.CacheEnabled,
		Extensions: []string(dom.CacheExtensions),
		DefaultTtl: int32(dom.CacheDefaultTtl),
		Generation: dom.Generation,
		MaxBytes:   dom.CacheMaxBytes,
	}
	if dom.CacheStaleIfError != nil {
		cache.StaleIfError = proto.Int32(int32(*dom.CacheStaleIfError))
	}
	if dom.CacheStaleWhileRevalidate != nil {
		cache.StaleWhileRevalidate = proto.Int32(int32(*dom.CacheStaleWhileRevalidate))
	}
	return &snapshotv1.Domain{
		Id:       dom.Id,
		Hostname: dom.Hostname,
		Origin: &snapshotv1.Origin{
			Url:        dom.OriginUrl,
			HostHeader: dom.OriginHostHeader,
			SkipVerify: dom.OriginSkipVerify,
		},
		Cache:   cache,
		Regions: regions,
	}
}

func diff(oldDomains, newDomains map[string]*snapshotv1.Domain, oldCerts, newCerts map[string]*snapshotv1.Certificate) *snapshotv1.Delta {
	delta := &snapshotv1.Delta{}
	for _, name := range sortedKeys(newDomains) {
		if prev, ok := oldDomains[name]; !ok || !proto.Equal(prev, newDomains[name]) {
			delta.UpsertedDomains = append(delta.UpsertedDomains, newDomains[name])
		}
	}
	for _, name := range sortedKeys(oldDomains) {
		if _, ok := newDomains[name]; !ok {
			delta.DeletedDomains = append(delta.DeletedDomains, name)
		}
	}
	for _, name := range sortedKeys(newCerts) {
		if prev, ok := oldCerts[name]; !ok || !proto.Equal(prev, newCerts[name]) {
			delta.UpsertedCertificates = append(delta.UpsertedCertificates, newCerts[name])
		}
	}
	for _, name := range sortedKeys(oldCerts) {
		if _, ok := newCerts[name]; !ok {
			delta.DeletedCertificates = append(delta.DeletedCertificates, name)
		}
	}
	return delta
}

func empty(delta *snapshotv1.Delta) bool {
	return len(delta.UpsertedDomains) == 0 && len(delta.DeletedDomains) == 0 &&
		len(delta.UpsertedCertificates) == 0 && len(delta.DeletedCertificates) == 0
}

func sortedKeys[V any](m map[string]V) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	return keys
}
