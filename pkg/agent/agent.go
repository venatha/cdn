package agent

import (
	"cdn/pkg/bgp"
	"cdn/pkg/config"
	"cdn/pkg/snapshot/snapshotv1"
	"context"
	"crypto/tls"
	"errors"
	"net"
	"net/http"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus/promhttp"
	log "github.com/sirupsen/logrus"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/keepalive"
)

const (
	reportInterval = 30 * time.Second
	retryInterval  = 2 * time.Second
	// announceAfter is how long the edge must have been ready before its routes are announced.
	announceAfter = 10 * time.Second
	// edgeExitWait bounds how long a stopping agent keeps its BGP sessions up while the edge drains.
	edgeExitWait = 70 * time.Second
)

type Agent struct {
	node        string
	adminAddr   string
	edge        snapshotv1.EdgeClient
	distributor snapshotv1.DistributorClient
	speaker     *bgp.Speaker

	mu         sync.Mutex
	status     *snapshotv1.Status
	routing    *snapshotv1.Routing
	routerId   string
	readySince time.Time
	stopping   bool
	reports    chan struct{}
	routes     chan struct{}
}

type token struct {
	value     string
	plaintext bool
}

func (t token) GetRequestMetadata(context.Context, ...string) (map[string]string, error) {
	return map[string]string{"authorization": "Bearer " + t.value}, nil
}

func (t token) RequireTransportSecurity() bool {
	return !t.plaintext
}

func New(cfg config.Agent) *Agent {
	edgeConn, err := grpc.NewClient("unix://"+cfg.SocketPath, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		log.WithFields(log.Fields{"path": cfg.SocketPath}).WithError(err).Fatal("Failed to create edge client")
	}

	plaintext := isLocal(cfg.DistributorAddr)
	transport := credentials.NewTLS(&tls.Config{MinVersion: tls.VersionTLS12})
	if plaintext {
		transport = insecure.NewCredentials()
	}
	distConn, err := grpc.NewClient(cfg.DistributorAddr,
		grpc.WithTransportCredentials(transport),
		grpc.WithPerRPCCredentials(token{value: cfg.Token, plaintext: plaintext}),
		grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(snapshotv1.MaxMessageBytes)),
		grpc.WithKeepaliveParams(keepalive.ClientParameters{Time: 30 * time.Second, Timeout: 10 * time.Second}),
	)
	if err != nil {
		log.WithFields(log.Fields{"addr": cfg.DistributorAddr}).WithError(err).Fatal("Failed to create distributor client")
	}

	a := &Agent{
		node:        cfg.NodeName,
		adminAddr:   cfg.AdminAddr,
		edge:        snapshotv1.NewEdgeClient(edgeConn),
		distributor: snapshotv1.NewDistributorClient(distConn),
		reports:     make(chan struct{}, 1),
		routes:      make(chan struct{}, 1),
	}
	if len(cfg.Bgp.Neighbors) == 0 {
		log.Warn("No BGP neighbors configured, not announcing routes")
	} else {
		a.speaker = bgp.New(cfg.Bgp)
	}
	return a
}

func isLocal(addr string) bool {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		host = addr
	}
	return host == "localhost" || host == "127.0.0.1" || host == "::1"
}

func (a *Agent) Run() {
	go a.serveAdmin()
	if a.speaker != nil {
		go a.watchRoutes()
	}
	for {
		err := a.syncEdge()
		log.WithError(err).Error("Edge stream stopped, retrying")
		time.Sleep(retryInterval)
	}
}

// Shutdown withdraws the routes, then keeps the BGP sessions up until the edge has drained and exited.
func (a *Agent) Shutdown() {
	a.mu.Lock()
	a.stopping = true
	a.mu.Unlock()
	if a.speaker == nil {
		return
	}
	a.applyRoutes()

	deadline := time.Now().Add(edgeExitWait)
	for time.Now().Before(deadline) {
		a.mu.Lock()
		gone := a.status == nil
		a.mu.Unlock()
		if gone {
			break
		}
		time.Sleep(time.Second)
	}
	a.speaker.Stop()
}

func (a *Agent) serveAdmin() {
	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.Handler())
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	srv := &http.Server{Addr: a.adminAddr, Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	log.WithFields(log.Fields{"addr": a.adminAddr}).Info("Admin listening")
	if err := srv.ListenAndServe(); err != nil {
		log.WithError(err).Fatal("Admin server failed")
	}
}

// syncEdge relays updates to the edge and keeps its status, subscribing to the distributor for as long as the edge is connected.
func (a *Agent) syncEdge() error {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	edge, err := a.edge.Sync(ctx)
	if err != nil {
		return err
	}
	st, err := edge.Recv()
	if err != nil {
		return err
	}
	a.setStatus(st)
	defer a.setStatus(nil)
	log.WithFields(log.Fields{"applied_version": st.AppliedVersion, "ready": st.Ready}).Info("Edge connected")

	updates := make(chan *snapshotv1.Update)
	go a.syncDistributor(ctx, updates)

	errc := make(chan error, 1)
	go func() {
		for {
			st, err := edge.Recv()
			if err != nil {
				errc <- err
				return
			}
			a.setStatus(st)
		}
	}()

	for {
		select {
		case err := <-errc:
			return err
		case u := <-updates:
			if err := edge.Send(u); err != nil {
				return err
			}
		}
	}
}

func (a *Agent) syncDistributor(ctx context.Context, updates chan<- *snapshotv1.Update) {
	for {
		err := a.subscribe(ctx, updates)
		if ctx.Err() != nil {
			return
		}
		log.WithError(err).Error("Distributor stream stopped, retrying")
		select {
		case <-ctx.Done():
			return
		case <-time.After(retryInterval):
		}
	}
}

func (a *Agent) subscribe(ctx context.Context, updates chan<- *snapshotv1.Update) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	dist, err := a.distributor.Subscribe(ctx)
	if err != nil {
		return err
	}
	if err := dist.Send(a.report()); err != nil {
		return err
	}
	log.Info("Subscribed to distributor")

	errc := make(chan error, 1)
	go func() {
		for {
			update, err := dist.Recv()
			if err != nil {
				errc <- err
				return
			}
			logUpdate(update)
			select {
			case updates <- update:
			case <-ctx.Done():
				return
			}
		}
	}()

	ticker := time.NewTicker(reportInterval)
	defer ticker.Stop()
	for {
		select {
		case err := <-errc:
			return err
		case <-ctx.Done():
			return ctx.Err()
		case <-a.reports:
		case <-ticker.C:
		}
		if err := dist.Send(a.report()); err != nil {
			return err
		}
	}
}

func logUpdate(update *snapshotv1.Update) {
	switch {
	case update.GetSnapshot() != nil:
		snap := update.GetSnapshot()
		log.WithFields(log.Fields{"version": snap.Version, "domains": len(snap.Domains)}).Info("Received snapshot")
	case update.GetDelta() != nil:
		delta := update.GetDelta()
		log.WithFields(log.Fields{"from_version": delta.FromVersion, "version": delta.Version}).Info("Received delta")
	case update.GetPurgeReset() != nil:
		log.WithFields(log.Fields{"seq": update.GetPurgeReset().Seq}).Warn("Received purge reset")
	case update.GetMembers() != nil:
		log.WithFields(log.Fields{"members": len(update.GetMembers().Members)}).Info("Received members")
	case update.GetRouting() != nil:
		log.WithFields(log.Fields{"prefixes": len(update.GetRouting().Prefixes)}).Info("Received routing")
	case update.GetMesh() != nil:
		log.WithFields(log.Fields{"certificate": len(update.GetMesh().CertPem) > 0}).Info("Received mesh certificate")
	}
}

// setStatus records the edge's latest status, or nil once it has disconnected.
func (a *Agent) setStatus(st *snapshotv1.Status) {
	a.mu.Lock()
	prev := a.status
	a.status = st
	switch {
	case st == nil || !st.Ready:
		a.readySince = time.Time{}
	case a.readySince.IsZero():
		a.readySince = time.Now()
	}
	if st.GetRouting() != nil {
		a.routing = st.Routing
	}
	if host, _, err := net.SplitHostPort(st.GetPeerAddr()); err == nil {
		a.routerId = host
	}
	a.mu.Unlock()

	if st != nil && prev != nil {
		if st.Error != "" {
			log.WithFields(log.Fields{"applied_version": st.AppliedVersion}).WithError(errors.New(st.Error)).Error("Edge rejected config")
		} else if st.AppliedVersion != prev.AppliedVersion {
			log.WithFields(log.Fields{"applied_version": st.AppliedVersion}).Info("Edge applied config")
		}
	}
	for _, ch := range []chan struct{}{a.reports, a.routes} {
		select {
		case ch <- struct{}{}:
		default:
		}
	}
}

// report describes the edge for the distributor. The peer address is left out until the edge has a mesh certificate,
// which keeps it out of the ring.
func (a *Agent) report() *snapshotv1.AgentReport {
	a.mu.Lock()
	defer a.mu.Unlock()
	st := a.status
	r := &snapshotv1.AgentReport{
		Node:           a.node,
		AppliedVersion: st.GetAppliedVersion(),
		AppliedPurge:   st.GetAppliedPurge(),
		Ready:          st.GetReady(),
		Error:          st.GetError(),
		Csr:            st.GetCsr(),
		Latency:        st.GetLatency(),
	}
	if st.GetMeshReady() {
		r.PeerAddr = st.GetPeerAddr()
	}
	return r
}

func (a *Agent) watchRoutes() {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-a.routes:
		case <-ticker.C:
		}
		a.applyRoutes()
	}
}

// applyRoutes announces while the edge has been ready for announceAfter, and withdraws otherwise.
func (a *Agent) applyRoutes() {
	a.mu.Lock()
	st, routing, routerId := a.status, a.routing, a.routerId
	readySince, stopping := a.readySince, a.stopping
	a.mu.Unlock()

	reason := ""
	switch {
	case stopping:
		reason = "shutdown"
	case st == nil:
		reason = "edge_disconnected"
	case !st.Ready || time.Since(readySince) < announceAfter:
		reason = "edge_not_ready"
	case len(routing.GetPrefixes())+len(routing.GetUnicast()) == 0:
		reason = "no_prefixes"
	}
	a.speaker.Apply(routerId, routing, reason == "", reason)
}
