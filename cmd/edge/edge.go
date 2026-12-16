package main

import (
	"cdn/pkg/cache"
	"cdn/pkg/config"
	"cdn/pkg/store"
	"crypto/tls"
	"fmt"
	"net/http"
	"time"

	log "github.com/sirupsen/logrus"
)

var edgeCache *cache.Stage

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

	edgeCache = cache.NewStage(cache.NewHybridCache(1000, "localhost:6379"))

	etcdStore := store.NewStore(cfg.EtcdEndpoints)
	etcdStore.Watch()

	http.HandleFunc("/", handler)

	httpServer := &http.Server{
		Addr:              cfg.HttpAddr,
		ReadHeaderTimeout: 10 * time.Second,
		IdleTimeout:       120 * time.Second,
	}

	go func() {
		log.Println("edge listening on " + cfg.HttpAddr)
		if err := httpServer.ListenAndServe(); err != nil {
			log.Fatal(err)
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

	log.Println("edge listening on " + cfg.HttpsAddr + " (SNI enabled)")
	log.Fatal(httpsServer.ListenAndServeTLS("", ""))
}
