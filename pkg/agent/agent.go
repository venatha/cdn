package agent

import (
	"cdn/pkg/config"
	"cdn/pkg/snapshot/snapshotv1"
	"context"
	"crypto/tls"
	"errors"
	"net"
	"time"

	log "github.com/sirupsen/logrus"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/keepalive"
)

const reportInterval = 30 * time.Second

type Agent struct {
	node        string
	edge        snapshotv1.EdgeClient
	distributor snapshotv1.DistributorClient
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

	return &Agent{
		node:        cfg.NodeName,
		edge:        snapshotv1.NewEdgeClient(edgeConn),
		distributor: snapshotv1.NewDistributorClient(distConn),
	}
}

func isLocal(addr string) bool {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		host = addr
	}
	return host == "localhost" || host == "127.0.0.1" || host == "::1"
}

func (a *Agent) Run() {
	for {
		err := a.sync()
		log.WithError(err).Error("Sync stopped, retrying")
		time.Sleep(2 * time.Second)
	}
}

// sync relays updates from the distributor to the edge and the edge's status back, until either stream fails.
func (a *Agent) sync() error {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	edge, err := a.edge.Sync(ctx)
	if err != nil {
		return err
	}
	status, err := edge.Recv()
	if err != nil {
		return err
	}
	log.WithFields(log.Fields{"applied_version": status.AppliedVersion, "ready": status.Ready}).Info("Edge connected")

	dist, err := a.distributor.Subscribe(ctx)
	if err != nil {
		return err
	}
	if err := dist.Send(a.report(status)); err != nil {
		return err
	}
	log.Info("Subscribed to distributor")

	errc := make(chan error, 2)
	statuses := make(chan *snapshotv1.Status)
	go func() {
		for {
			update, err := dist.Recv()
			if err != nil {
				errc <- err
				return
			}
			if snap := update.GetSnapshot(); snap != nil {
				log.WithFields(log.Fields{"version": snap.Version, "domains": len(snap.Domains)}).Info("Received snapshot")
			} else if delta := update.GetDelta(); delta != nil {
				log.WithFields(log.Fields{"from_version": delta.FromVersion, "version": delta.Version}).Info("Received delta")
			} else if reset := update.GetPurgeReset(); reset != nil {
				log.WithFields(log.Fields{"seq": reset.Seq}).Warn("Received purge reset")
			} else if members := update.GetMembers(); members != nil {
				log.WithFields(log.Fields{"members": len(members.Members)}).Info("Received members")
			}
			if err := edge.Send(update); err != nil {
				errc <- err
				return
			}
		}
	}()
	go func() {
		for {
			st, err := edge.Recv()
			if err != nil {
				errc <- err
				return
			}
			select {
			case statuses <- st:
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
		case st := <-statuses:
			if st.Error != "" {
				log.WithFields(log.Fields{"applied_version": st.AppliedVersion}).WithError(errors.New(st.Error)).Error("Edge rejected config")
			} else if st.AppliedVersion != status.AppliedVersion {
				log.WithFields(log.Fields{"applied_version": st.AppliedVersion}).Info("Edge applied config")
			}
			status = st
			if err := dist.Send(a.report(status)); err != nil {
				return err
			}
		case <-ticker.C:
			if err := dist.Send(a.report(status)); err != nil {
				return err
			}
		}
	}
}

func (a *Agent) report(st *snapshotv1.Status) *snapshotv1.AgentReport {
	return &snapshotv1.AgentReport{
		Node:           a.node,
		AppliedVersion: st.AppliedVersion,
		AppliedPurge:   st.AppliedPurge,
		Ready:          st.Ready,
		Error:          st.Error,
		PeerAddr:       st.PeerAddr,
	}
}
