package store

import (
	"cdn/pkg/filters"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httputil"
	"net/url"
	"path"
	"strings"
	"time"

	log "github.com/sirupsen/logrus"

	clientv3 "go.etcd.io/etcd/client/v3"
)

const (
	rootPrefix   = "/cdn/"
	domainPrefix = "/cdn/domains/"
	certPrefix   = "/cdn/certs/"
)

var (
	transport         = newTransport(false)
	insecureTransport = newTransport(true)
)

type Store struct {
	cli *clientv3.Client
}

func NewStore(etcdHosts []string) *Store {
	cli, err := clientv3.New(clientv3.Config{
		Endpoints: etcdHosts,
	})
	if err != nil {
		log.WithError(err).Fatal("Failed to create etcd client")
	}
	return &Store{cli: cli}
}

func (s *Store) LoadAll() (int64, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	resp, err := s.cli.Get(ctx, rootPrefix, clientv3.WithPrefix())
	if err != nil {
		metricConfigReloads.WithLabelValues("error").Inc()
		return 0, err
	}

	rt := &Runtime{
		Domains: map[string]*Site{},
		Certs:   map[string]*tls.Certificate{},
	}
	pems := map[string]map[string][]byte{}

	for _, kv := range resp.Kvs {
		key := string(kv.Key)

		switch {
		case strings.HasPrefix(key, domainPrefix):
			log.WithFields(log.Fields{"domain": strings.TrimPrefix(key, domainPrefix)}).Info("Loading domain")
			var d DomainConfig
			if err := json.Unmarshal(kv.Value, &d); err != nil {
				log.WithFields(log.Fields{"key": key}).WithError(err).Error("Failed to unmarshal domain config")
				continue
			}

			site, err := s.buildSite(d)
			if err != nil {
				log.WithFields(log.Fields{"domain": d.Domain}).WithError(err).Error("Cannot build site")
				continue
			}
			rt.Domains[d.Domain] = site

		case strings.HasPrefix(key, certPrefix):
			domain, part := path.Split(strings.TrimPrefix(key, certPrefix))
			domain = strings.TrimSuffix(domain, "/")
			if pems[domain] == nil {
				pems[domain] = map[string][]byte{}
			}
			pems[domain][part] = kv.Value
		}
	}

	for domain, p := range pems {
		cert, err := tls.X509KeyPair(p["cert"], p["key"])
		if err != nil {
			log.WithFields(log.Fields{"domain": domain}).WithError(err).Error("Failed to load certificate")
			continue
		}
		rt.Certs[domain] = &cert
	}

	SetRuntime(rt)
	ready.Store(true)

	metricConfigReloads.WithLabelValues("applied").Inc()
	metricConfigDomains.Set(float64(len(rt.Domains)))
	metricConfigLastReload.SetToCurrentTime()

	return resp.Header.Revision, nil
}

func (s *Store) Watch() {
	rev, err := s.LoadAll()
	go func() {
		for {
			if err != nil {
				log.WithError(err).Error("Failed to load config, retrying")
				time.Sleep(5 * time.Second)
				rev, err = s.LoadAll()
				continue
			}

			s.watch(rev)
			log.Warn("Config watch closed, reloading")
			time.Sleep(time.Second)
			rev, err = s.LoadAll()
		}
	}()
}

func (s *Store) watch(rev int64) {
	ctx, cancel := context.WithCancel(clientv3.WithRequireLeader(context.Background()))
	defer cancel()

	ch := s.cli.Watch(ctx, rootPrefix, clientv3.WithPrefix(), clientv3.WithRev(rev+1))
	for resp := range ch {
		if err := resp.Err(); err != nil {
			log.WithError(err).Error("Config watch failed")
			return
		}
		if _, err := s.LoadAll(); err != nil {
			log.WithError(err).Error("Failed to reload config")
			return
		}
	}
}

func (s *Store) buildSite(cfg DomainConfig) (*Site, error) {
	target, err := url.Parse(cfg.Origin)
	if err != nil {
		return nil, err
	}

	phased := make([][]any, filters.PhaseCount)
	for _, fc := range cfg.Filters {
		if !fc.Enabled {
			continue
		}

		raw, phase, err := filters.Create(fc.Name, fc.Config)
		if err != nil {
			log.WithFields(log.Fields{
				"domain": cfg.Domain,
				"filter": fc.Name,
			}).WithError(err).Error("Failed to create filter")
			continue
		}
		phased[phase] = append(phased[phase], raw)
	}

	var reqFilters []filters.RequestFilter
	var respFilters []filters.ResponseFilter
	var logFilters []filters.ResponseFilter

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
	proxy.ModifyResponse = func(resp *http.Response) error {
		resp.Body = &countingBody{ReadCloser: resp.Body, domain: cfg.Domain}
		return nil
	}
	proxy.ErrorHandler = func(w http.ResponseWriter, r *http.Request, err error) {
		if !errors.Is(err, context.Canceled) {
			log.WithFields(log.Fields{
				"domain":     cfg.Domain,
				"request_id": r.Header.Get("X-Request-Id"),
			}).WithError(err).Error("Origin request failed")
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
