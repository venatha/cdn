package agent

import (
	"cdn/pkg/config"
	"cdn/pkg/snapshot/snapshotv1"
	"context"
	"errors"
	"strings"
	"time"

	log "github.com/sirupsen/logrus"
	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

type Agent struct {
	etcd *clientv3.Client
	edge snapshotv1.EdgeClient
}

func New(cfg config.Agent) *Agent {
	cli, err := clientv3.New(clientv3.Config{Endpoints: cfg.EtcdEndpoints})
	if err != nil {
		log.WithError(err).Fatal("Failed to create etcd client")
	}

	conn, err := grpc.NewClient("unix://"+cfg.SocketPath, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		log.WithFields(log.Fields{"path": cfg.SocketPath}).WithError(err).Fatal("Failed to create edge client")
	}

	return &Agent{etcd: cli, edge: snapshotv1.NewEdgeClient(conn)}
}

func (a *Agent) Run() {
	for {
		err := a.sync()
		log.WithError(err).Error("Edge sync stopped, retrying")
		time.Sleep(time.Second)
	}
}

func (a *Agent) sync() error {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	stream, err := a.edge.Sync(ctx)
	if err != nil {
		return err
	}
	status, err := stream.Recv()
	if err != nil {
		return err
	}
	log.WithFields(log.Fields{"applied_version": status.AppliedVersion, "ready": status.Ready}).Info("Edge connected")

	snap, purges, rev, err := a.load(ctx)
	if err != nil {
		return err
	}
	if snap.Version != status.AppliedVersion {
		if err := sendSnapshot(stream, snap); err != nil {
			return err
		}
	}
	for _, p := range purges {
		if err := sendPurge(stream, p); err != nil {
			return err
		}
	}

	errc := make(chan error, 1)
	go func() {
		for {
			st, err := stream.Recv()
			if err != nil {
				errc <- err
				return
			}
			if st.Error != "" {
				log.WithFields(log.Fields{"applied_version": st.AppliedVersion}).WithError(errors.New(st.Error)).Error("Edge rejected config")
				continue
			}
			log.WithFields(log.Fields{"applied_version": st.AppliedVersion}).Info("Edge applied config")
		}
	}()

	watch := a.etcd.Watch(clientv3.WithRequireLeader(ctx), rootPrefix, clientv3.WithPrefix(), clientv3.WithRev(rev+1))
	for {
		select {
		case err := <-errc:
			return err
		case resp, ok := <-watch:
			if !ok {
				return errors.New("etcd watch closed")
			}
			if err := resp.Err(); err != nil {
				return err
			}

			reload := false
			var purges []*snapshotv1.Purge
			for _, ev := range resp.Events {
				key := string(ev.Kv.Key)
				if !strings.HasPrefix(key, purgePrefix) {
					reload = true
					continue
				}
				if ev.Type != clientv3.EventTypePut {
					continue
				}
				p, err := purgeFor(key, ev.Kv.Value)
				if err != nil {
					log.WithFields(log.Fields{"key": key}).WithError(err).Error("Invalid purge")
					continue
				}
				purges = append(purges, p)
			}

			if reload {
				snap, _, _, err := a.load(ctx)
				if err != nil {
					return err
				}
				if err := sendSnapshot(stream, snap); err != nil {
					return err
				}
			}
			for _, p := range purges {
				if err := sendPurge(stream, p); err != nil {
					return err
				}
			}
		}
	}
}

func sendSnapshot(stream snapshotv1.Edge_SyncClient, snap *snapshotv1.Snapshot) error {
	log.WithFields(log.Fields{"version": snap.Version, "domains": len(snap.Domains)}).Info("Sending snapshot")
	return stream.Send(&snapshotv1.Update{Update: &snapshotv1.Update_Snapshot{Snapshot: snap}})
}

func sendPurge(stream snapshotv1.Edge_SyncClient, p *snapshotv1.Purge) error {
	log.WithFields(log.Fields{"id": p.Id, "domain": p.Hostname, "paths": len(p.Paths)}).Info("Sending purge")
	return stream.Send(&snapshotv1.Update{Update: &snapshotv1.Update_Purge{Purge: p}})
}
