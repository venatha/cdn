package main

import (
	"cdn/pkg/cache"
	"cdn/pkg/config"
	"cdn/pkg/filters"
	"cdn/pkg/peer"
	"cdn/pkg/pullzone"
	"cdn/pkg/ring"
	"cdn/pkg/store"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus/promhttp"
	log "github.com/sirupsen/logrus"
)

const (
	// withdrawDelay keeps accepting connections after the agent withdraws the routes, while routers move traffic away.
	withdrawDelay = 10 * time.Second
	drainTimeout  = 30 * time.Second
)

var (
	edgeCache *cache.Stage
	edgeZones *pullzone.Client
)

func getCertificate(hello *tls.ClientHelloInfo) (*tls.Certificate, error) {
	if cert, ok := store.GetRuntime().Cert(store.NormaliseHost(hello.ServerName)); ok {
		return cert, nil
	}
	return nil, fmt.Errorf("no certificate for %q", hello.ServerName)
}

func main() {
	cfg, err := config.Load()
	if err != nil {
		log.WithError(err).Fatal("Failed to load config")
	}

	cacheStore := cache.New(cfg.Edge.Cache)
	edgeStore := store.NewStore(cfg.Edge)
	edgeZones, err = pullzone.NewClient(edgeStore.Mesh, cfg.Edge.MeshAddr)
	if err != nil {
		log.WithError(err).Fatal("Invalid mesh_addr")
	}
	edgeStore.OnRegions = edgeZones.Update
	edgeStore.Latency = edgeZones.Latency
	go edgeZones.Probe()

	var peerServer *http.Server
	if cfg.Edge.PeerNetwork == "" {
		log.Warn("No peer_network set, serving every key from this node")
		edgeCache = cache.NewStage(cacheStore, nil, edgeZones)
	} else {
		peerRing := ring.New()
		edgeStore.OnMembers = peerRing.Update
		edgeCache = cache.NewStage(cacheStore, peer.NewClient(edgeStore.Mesh, peerRing), edgeZones)

		peerServer, edgeStore.PeerAddr, err = peer.NewServer(cfg.Edge, edgeStore.Mesh, func(c *filters.Context, site *store.Site) {
			edgeCache.HandleOwner(c, site, func(c *filters.Context) { site.Proxy.ServeHTTP(c.Writer, c.Request) })
		})
		if err != nil {
			log.WithError(err).Fatal("Failed to set up peer listener")
		}
		go func() {
			log.WithFields(log.Fields{"addr": peerServer.Addr}).Info("Peer listening")
			if err := peerServer.ListenAndServeTLS("", ""); err != nil && !errors.Is(err, http.ErrServerClosed) {
				log.WithError(err).Fatal("Peer server failed")
			}
		}()
	}

	meshServer := pullzone.NewServer(cfg.Edge.MeshAddr, edgeStore.Mesh, func(c *filters.Context, site *store.Site) {
		edgeCache.HandleMesh(c, site, func(c *filters.Context) { site.Proxy.ServeHTTP(c.Writer, c.Request) })
	})
	go func() {
		log.WithFields(log.Fields{"addr": meshServer.Addr}).Info("Mesh listening")
		if err := meshServer.ListenAndServeTLS("", ""); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.WithError(err).Fatal("Mesh server failed")
		}
	}()

	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.Handler())
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	mux.HandleFunc("/readyz", func(w http.ResponseWriter, _ *http.Request) {
		if store.Ready() && !store.Draining() {
			w.WriteHeader(http.StatusOK)
			return
		}
		w.WriteHeader(http.StatusServiceUnavailable)
	})
	admin := &http.Server{
		Addr:              cfg.Edge.AdminAddr,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}

	go func() {
		log.WithFields(log.Fields{"addr": cfg.Edge.AdminAddr}).Info("Admin listening")
		if err := admin.ListenAndServe(); err != nil {
			log.WithError(err).Fatal("Admin server failed")
		}
	}()

	edgeStore.OnPurge = cacheStore.Purge
	edgeStore.OnWipe = cacheStore.Wipe
	edgeStore.Start()

	http.HandleFunc("/", handler)

	httpServer := &http.Server{
		Addr:              cfg.Edge.HttpAddr,
		ReadHeaderTimeout: 10 * time.Second,
		IdleTimeout:       120 * time.Second,
	}

	go func() {
		log.WithFields(log.Fields{"addr": cfg.Edge.HttpAddr}).Info("HTTP listening")
		if err := httpServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.WithError(err).Fatal("HTTP server failed")
		}
	}()

	httpsServer := &http.Server{
		Addr: cfg.Edge.HttpsAddr,
		TLSConfig: &tls.Config{
			GetCertificate: getCertificate,
			MinVersion:     tls.VersionTLS12,
		},
		ReadHeaderTimeout: 10 * time.Second,
		IdleTimeout:       120 * time.Second,
	}

	go func() {
		log.WithFields(log.Fields{"addr": cfg.Edge.HttpsAddr}).Info("HTTPS listening")
		if err := httpsServer.ListenAndServeTLS("", ""); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.WithError(err).Fatal("HTTPS server failed")
		}
	}()

	stop := make(chan os.Signal, 1)
	signal.Notify(stop, syscall.SIGINT, syscall.SIGTERM)
	<-stop

	log.WithFields(log.Fields{"delay": withdrawDelay.String()}).Info("Withdrawing routes")
	edgeStore.Drain()
	time.Sleep(withdrawDelay)

	log.WithFields(log.Fields{"timeout": drainTimeout.String()}).Info("Draining connections")
	servers := []*http.Server{httpServer, httpsServer, meshServer}
	if peerServer != nil {
		servers = append(servers, peerServer)
	}
	drain(servers...)
	edgeStore.SaveState()
	log.Info("Shut down")
}

// drain stops accepting connections and waits for in-flight requests, closing whatever is left after drainTimeout.
func drain(servers ...*http.Server) {
	ctx, cancel := context.WithTimeout(context.Background(), drainTimeout)
	defer cancel()

	var wg sync.WaitGroup
	for _, srv := range servers {
		wg.Go(func() {
			if err := srv.Shutdown(ctx); err != nil {
				log.WithFields(log.Fields{"addr": srv.Addr}).WithError(err).Warn("Connections still open after drain, closing")
				srv.Close()
			}
		})
	}
	wg.Wait()
}
