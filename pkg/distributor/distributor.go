package distributor

import (
	"cdn/pkg/config"
	"cdn/pkg/database"
	"cdn/pkg/mesh"
	"cdn/pkg/snapshot/snapshotv1"
	"context"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/fernet/fernet-go"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	log "github.com/sirupsen/logrus"
)

const (
	leaderLock    = 7147
	pollInterval  = time.Second
	debounce      = 2 * time.Second
	maxDelay      = 10 * time.Second
	compileEvery  = time.Minute
	keepVersions  = 1000
	snapshotEvery = 50
)

type Distributor struct {
	cfg  config.Distributor
	db   *database.Database
	keys []*fernet.Key

	mu              sync.RWMutex
	version         uint64
	domains         map[string]*snapshotv1.Domain
	certs           map[string]*snapshotv1.Certificate
	promoted        uint64
	promotedDomains map[string]*snapshotv1.Domain
	promotedCerts   map[string]*snapshotv1.Certificate
	snapshotVersion uint64
	history         []*snapshotv1.Delta
	defaultCert     *snapshotv1.Certificate
	subscribers     map[*subscriber]struct{}
	canary          map[string]bool
	halted          bool
	rolledBack      bool
	reason          string
	started         time.Time
	routing         map[string]*snapshotv1.Routing
	regions         map[string]*snapshotv1.Regions
	rtt             map[string]map[string]time.Duration
	ca              *mesh.CA

	purgeSeq atomic.Uint64
	ready    atomic.Bool
	snapshotv1.UnimplementedDistributorServer
}

func New(cfg config.Distributor) *Distributor {
	keys, err := fernet.DecodeKeys(cfg.EncryptionKey)
	if err != nil {
		log.WithError(err).Fatal("Invalid encryption_key")
	}
	if cfg.CaCertFile == "" {
		log.Warn("No ca_cert_file set, edges get no mesh certificates")
	}
	db := database.NewDatabase(cfg.Database)
	if err := db.Connect(); err != nil {
		log.WithError(err).Fatal("Failed to connect to database")
	}
	return &Distributor{
		cfg:             cfg,
		db:              db,
		keys:            keys,
		domains:         map[string]*snapshotv1.Domain{},
		certs:           map[string]*snapshotv1.Certificate{},
		promotedDomains: map[string]*snapshotv1.Domain{},
		promotedCerts:   map[string]*snapshotv1.Certificate{},
		subscribers:     map[*subscriber]struct{}{},
		canary:          map[string]bool{},
	}
}

func (d *Distributor) Run() {
	go d.serveAdmin()

	log.Info("Waiting for distributor lock")
	conn, err := d.db.WaitForLock(context.Background(), leaderLock)
	if err != nil {
		log.WithError(err).Fatal("Failed to take distributor lock")
	}
	go func() {
		for range time.Tick(10 * time.Second) {
			if err := conn.PingContext(context.Background()); err != nil {
				log.WithError(err).Fatal("Lost distributor lock connection")
			}
		}
	}()
	log.Info("Distributor lock acquired")

	if err := d.load(); err != nil {
		log.WithError(err).Fatal("Failed to load config versions")
	}
	if err := d.compile(); err != nil {
		log.WithError(err).Error("Failed to compile config")
	}
	_, latest, err := d.db.PurgeBounds()
	if err != nil {
		log.WithError(err).Fatal("Failed to load purges")
	}
	d.purgeSeq.Store(latest)
	go d.watchPurges()
	go d.watchRollout()
	d.started = time.Now()
	time.AfterFunc(membersGrace, func() {
		d.mu.RLock()
		d.wakeLocked()
		d.mu.RUnlock()
	})
	go d.serve()
	d.ready.Store(true)
	d.watch()
}

// watch recompiles after database changes settle, and every minute for default certificate renewals.
func (d *Distributor) watch() {
	var last int64 = -1
	var firstChange, lastChange time.Time
	lastCompile := time.Now()

	for range time.Tick(pollInterval) {
		counter, err := d.db.ConfigChanges()
		if err != nil {
			log.WithError(err).Error("Failed to read config changes")
			continue
		}
		now := time.Now()
		if counter != last {
			if last != -1 && firstChange.IsZero() {
				firstChange = now
			}
			last = counter
			lastChange = now
		}

		pending := !firstChange.IsZero() && (now.Sub(lastChange) >= debounce || now.Sub(firstChange) >= maxDelay)
		if !pending && now.Sub(lastCompile) < compileEvery {
			continue
		}
		if err := d.compile(); err != nil {
			log.WithError(err).Error("Failed to compile config")
			continue
		}
		firstChange = time.Time{}
		lastCompile = now
	}
}

func (d *Distributor) Shutdown() {
	if !d.ready.Load() {
		return
	}
	if err := d.saveSnapshot(); err != nil {
		log.WithError(err).Error("Failed to save config snapshot")
	}
}

func (d *Distributor) serveAdmin() {
	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.Handler())
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	mux.HandleFunc("/readyz", func(w http.ResponseWriter, _ *http.Request) {
		if d.ready.Load() {
			w.WriteHeader(http.StatusOK)
			return
		}
		w.WriteHeader(http.StatusServiceUnavailable)
	})
	srv := &http.Server{Addr: d.cfg.AdminAddr, Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	log.WithFields(log.Fields{"addr": d.cfg.AdminAddr}).Info("Admin listening")
	if err := srv.ListenAndServe(); err != nil {
		log.WithError(err).Fatal("Admin server failed")
	}
}
