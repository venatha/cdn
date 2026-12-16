package main

import (
	"cdn/pkg/cache"
	"cdn/pkg/config"
	"cdn/pkg/store"
	"crypto/tls"
	"fmt"
	"net/http"
	"time"

	"github.com/prometheus/client_golang/prometheus/promhttp"
	log "github.com/sirupsen/logrus"
)

var (
	edgeCache *cache.Stage
	edgePop   string
)

func getCertificate(hello *tls.ClientHelloInfo) (*tls.Certificate, error) {
	rt := store.GetRuntime()

	if cert, ok := rt.Certs[hello.ServerName]; ok {
		return cert, nil
	}
	if cert, ok := rt.Certs["default"]; ok {
		return cert, nil
	}
	return nil, fmt.Errorf("no certificate for %q", hello.ServerName)
}

func main() {
	cfg, err := config.Load()
	if err != nil {
		log.WithError(err).Fatal("Failed to load config")
	}

	edgePop = cfg.Pop
	cacheStore, err := cache.New(cfg.Cache)
	if err != nil {
		log.WithError(err).Fatal("Failed to open cache")
	}
	edgeCache = cache.NewStage(cacheStore)

	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.Handler())
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	mux.HandleFunc("/readyz", func(w http.ResponseWriter, _ *http.Request) {
		if store.Ready() {
			w.WriteHeader(http.StatusOK)
			return
		}
		w.WriteHeader(http.StatusServiceUnavailable)
	})
	admin := &http.Server{
		Addr:              cfg.AdminAddr,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}

	go func() {
		log.WithFields(log.Fields{"addr": cfg.AdminAddr}).Info("Admin listening")
		if err := admin.ListenAndServe(); err != nil {
			log.WithError(err).Fatal("Admin server failed")
		}
	}()

	etcdStore := store.NewStore(cfg.EtcdEndpoints)
	etcdStore.OnPurge = cacheStore.Purge
	etcdStore.Watch()

	http.HandleFunc("/", handler)

	httpServer := &http.Server{
		Addr:              cfg.HttpAddr,
		ReadHeaderTimeout: 10 * time.Second,
		IdleTimeout:       120 * time.Second,
	}

	go func() {
		log.WithFields(log.Fields{"addr": cfg.HttpAddr}).Info("HTTP listening")
		if err := httpServer.ListenAndServe(); err != nil {
			log.WithError(err).Fatal("HTTP server failed")
		}
	}()

	httpsServer := &http.Server{
		Addr: cfg.HttpsAddr,
		TLSConfig: &tls.Config{
			GetCertificate: getCertificate,
			MinVersion:     tls.VersionTLS12,
		},
		ReadHeaderTimeout: 10 * time.Second,
		IdleTimeout:       120 * time.Second,
	}

	log.WithFields(log.Fields{"addr": cfg.HttpsAddr}).Info("HTTPS listening")
	if err := httpsServer.ListenAndServeTLS("", ""); err != nil {
		log.WithError(err).Fatal("HTTPS server failed")
	}
}
