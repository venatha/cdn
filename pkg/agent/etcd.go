package agent

import (
	"cdn/pkg/snapshot/snapshotv1"
	"context"
	"crypto/tls"
	"encoding/json"
	"path"
	"strings"
	"time"

	log "github.com/sirupsen/logrus"
	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/protobuf/types/known/structpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const (
	rootPrefix   = "/cdn/"
	domainPrefix = "/cdn/domains/"
	certPrefix   = "/cdn/certs/"
	purgePrefix  = "/cdn/purge/"
)

type etcdDomain struct {
	Domain           string       `json:"domain"`
	Origin           string       `json:"origin"`
	OriginSkipVerify bool         `json:"origin_skip_verify"`
	Cache            etcdCache    `json:"cache"`
	Filters          []etcdFilter `json:"filters"`
}

type etcdCache struct {
	Enabled              bool     `json:"enabled"`
	Extensions           []string `json:"extensions"`
	DefaultTTL           int32    `json:"default_ttl"`
	Generation           int32    `json:"generation"`
	MaxBytes             int64    `json:"max_bytes"`
	StaleIfError         *int32   `json:"stale_if_error"`
	StaleWhileRevalidate *int32   `json:"stale_while_revalidate"`
}

type etcdFilter struct {
	Name    string         `json:"name"`
	Enabled bool           `json:"enabled"`
	Config  map[string]any `json:"config"`
}

type etcdPurge struct {
	Paths []string  `json:"paths"`
	At    time.Time `json:"at"`
	Soft  bool      `json:"soft"`
}

func (a *Agent) load(ctx context.Context) (*snapshotv1.Snapshot, []*snapshotv1.Purge, int64, error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()

	resp, err := a.etcd.Get(ctx, rootPrefix, clientv3.WithPrefix())
	if err != nil {
		return nil, nil, 0, err
	}

	snap := &snapshotv1.Snapshot{Version: uint64(resp.Header.Revision)}
	var purges []*snapshotv1.Purge
	pems := map[string]map[string][]byte{}

	for _, kv := range resp.Kvs {
		key := string(kv.Key)

		switch {
		case strings.HasPrefix(key, domainPrefix):
			d, err := domainFor(kv.Value)
			if err != nil {
				log.WithFields(log.Fields{"key": key}).WithError(err).Error("Invalid domain config")
				continue
			}
			snap.Domains = append(snap.Domains, d)

		case strings.HasPrefix(key, certPrefix):
			domain, part := path.Split(strings.TrimPrefix(key, certPrefix))
			domain = strings.TrimSuffix(domain, "/")
			if pems[domain] == nil {
				pems[domain] = map[string][]byte{}
			}
			pems[domain][part] = kv.Value

		case strings.HasPrefix(key, purgePrefix):
			p, err := purgeFor(key, kv.Value)
			if err != nil {
				log.WithFields(log.Fields{"key": key}).WithError(err).Error("Invalid purge")
				continue
			}
			purges = append(purges, p)
		}
	}

	for domain, p := range pems {
		if _, err := tls.X509KeyPair(p["cert"], p["key"]); err != nil {
			log.WithFields(log.Fields{"domain": domain}).WithError(err).Error("Invalid certificate")
			continue
		}
		snap.Certificates = append(snap.Certificates, &snapshotv1.Certificate{Hostname: domain, CertPem: p["cert"], KeyPem: p["key"]})
	}

	return snap, purges, resp.Header.Revision, nil
}

func domainFor(value []byte) (*snapshotv1.Domain, error) {
	var d etcdDomain
	if err := json.Unmarshal(value, &d); err != nil {
		return nil, err
	}

	dom := &snapshotv1.Domain{
		Hostname: d.Domain,
		Origin:   &snapshotv1.Origin{Url: d.Origin, SkipVerify: d.OriginSkipVerify},
		Cache: &snapshotv1.Cache{
			Enabled:              d.Cache.Enabled,
			Extensions:           d.Cache.Extensions,
			DefaultTtl:           d.Cache.DefaultTTL,
			Generation:           d.Cache.Generation,
			MaxBytes:             d.Cache.MaxBytes,
			StaleIfError:         d.Cache.StaleIfError,
			StaleWhileRevalidate: d.Cache.StaleWhileRevalidate,
		},
	}
	for _, f := range d.Filters {
		if f.Name == "logging" {
			continue
		}
		cfg, err := structpb.NewStruct(f.Config)
		if err != nil {
			return nil, err
		}
		dom.Rules = append(dom.Rules, &snapshotv1.Rule{Name: f.Name, Enabled: f.Enabled, Config: cfg})
	}
	return dom, nil
}

func purgeFor(key string, value []byte) (*snapshotv1.Purge, error) {
	var p etcdPurge
	if err := json.Unmarshal(value, &p); err != nil {
		return nil, err
	}

	domain, _, _ := strings.Cut(strings.TrimPrefix(key, purgePrefix), "/")
	urls := make([]string, len(p.Paths))
	for i, path := range p.Paths {
		urls[i] = "http://" + domain + path
	}
	purge := &snapshotv1.Purge{Id: key, Hostname: domain, Urls: urls, Soft: p.Soft}
	if !p.At.IsZero() {
		purge.At = timestamppb.New(p.At)
	}
	return purge, nil
}
