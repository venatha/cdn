package store

import (
	"cdn/pkg/filters"
	"context"
	"encoding/json"
	"net/url"

	log "github.com/sirupsen/logrus"

	clientv3 "go.etcd.io/etcd/client/v3"
)

const prefix = "/cdn/domains/"

type Store struct {
	cli *clientv3.Client
}

func NewStore(etcdHosts []string) *Store {
	cli, err := clientv3.New(clientv3.Config{
		Endpoints: etcdHosts,
	})
	if err != nil {
		log.Fatal(err)
	}
	return &Store{cli: cli}
}

func (s *Store) LoadAll() error {
	resp, err := s.cli.Get(context.Background(), prefix, clientv3.WithPrefix())
	if err != nil {
		return err
	}

	rt := &Runtime{
		Domains: map[string]*Site{},
	}

	for _, kv := range resp.Kvs {
		log.Info("Loading domain: ", string(kv.Key[len(prefix):]), "")
		var d DomainConfig
		if err := json.Unmarshal(kv.Value, &d); err != nil {
			log.WithError(err).Error("Failed to unmarshal domain config")
			continue
		}

		u, err := url.Parse(d.Origin)
		if err != nil {
			log.WithError(err).Error("Failed to parse domain origin")
			continue
		}

		site := s.buildSite(d)
		if site == nil {
			log.Info("Cannot build site for domain: ", d.Domain)
			continue
		}

		site.Origin = u
		rt.Domains[d.Domain] = site
	}

	SetRuntime(rt)
	return nil
}

func (s *Store) Watch() {
	ch := s.cli.Watch(context.Background(), prefix, clientv3.WithPrefix())
	go func() {
		for range ch {
			_ = s.LoadAll()
		}
	}()
}

func (s *Store) buildSite(cfg DomainConfig) *Site {
	target, err := url.Parse(cfg.Origin)
	if err != nil {
		return nil
	}

	var reqFilters []filters.RequestFilter
	var respFilters []filters.ResponseFilter

	for _, fc := range cfg.Filters {
		if !fc.Enabled {
			continue
		}

		raw, ok := filters.Create(fc.Name, fc.Config)
		if !ok {
			continue
		}

		if f, ok := raw.(filters.RequestFilter); ok {
			reqFilters = append(reqFilters, f)
		}
		if f, ok := raw.(filters.ResponseFilter); ok {
			respFilters = append(respFilters, f)
		}
	}

	return &Site{
		Config:      cfg,
		Origin:      target,
		ReqFilters:  reqFilters,
		RespFilters: respFilters,
	}
}

func (s *Store) GetCert(domain string) (certPEM, keyPEM []byte, err error) {
	ctx := context.Background()

	// Get cert
	certResp, err := s.cli.Get(ctx, "/cdn/certs/"+domain+"/cert")
	if err != nil || len(certResp.Kvs) == 0 {
		return nil, nil, err
	}

	// Get key
	keyResp, err := s.cli.Get(ctx, "/cdn/certs/"+domain+"/key")
	if err != nil || len(keyResp.Kvs) == 0 {
		return nil, nil, err
	}

	return certResp.Kvs[0].Value, keyResp.Kvs[0].Value, nil
}
