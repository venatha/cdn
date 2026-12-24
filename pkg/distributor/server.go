package distributor

import (
	"cdn/pkg/database"
	"cdn/pkg/snapshot/snapshotv1"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	log "github.com/sirupsen/logrus"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

type subscriber struct {
	regionId    string
	node        string
	wake        chan struct{}
	sent        atomic.Uint64
	purgeSent   uint64
	membersSent string
	routingSent *snapshotv1.Routing
	regionsSent *snapshotv1.Regions
	caSent      []byte
	csrSigned   []byte

	mu        sync.Mutex
	steps     []step
	peerAddr  string
	ready     bool
	csr       []byte
	latency   []*snapshotv1.Latency
	latencyAt time.Time
}

type regionKey struct{}

func (d *Distributor) serve() {
	lis, err := net.Listen("tcp", d.cfg.GrpcAddr)
	if err != nil {
		log.WithFields(log.Fields{"addr": d.cfg.GrpcAddr}).WithError(err).Fatal("Failed to listen")
	}
	srv := grpc.NewServer(
		grpc.StreamInterceptor(d.authenticate),
		grpc.KeepaliveParams(keepalive.ServerParameters{Time: 30 * time.Second, Timeout: 10 * time.Second}),
		grpc.KeepaliveEnforcementPolicy(keepalive.EnforcementPolicy{MinTime: 10 * time.Second, PermitWithoutStream: true}),
	)
	snapshotv1.RegisterDistributorServer(srv, d)

	log.WithFields(log.Fields{"addr": d.cfg.GrpcAddr}).Info("Distributor listening")
	if err := srv.Serve(lis); err != nil {
		log.WithError(err).Fatal("Distributor server failed")
	}
}

type regionStream struct {
	grpc.ServerStream
	ctx context.Context
}

func (s *regionStream) Context() context.Context {
	return s.ctx
}

func (d *Distributor) authenticate(srv any, ss grpc.ServerStream, _ *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
	md, _ := metadata.FromIncomingContext(ss.Context())
	vals := md.Get("authorization")
	if len(vals) == 0 {
		return status.Error(codes.Unauthenticated, "missing token")
	}
	token, ok := strings.CutPrefix(vals[0], "Bearer ")
	if !ok || token == "" {
		return status.Error(codes.Unauthenticated, "invalid token")
	}
	hash := sha256.Sum256([]byte(token))
	region, err := d.db.GetRegionByTokenHash(hex.EncodeToString(hash[:]))
	if errors.Is(err, database.ErrNotFound) {
		return status.Error(codes.Unauthenticated, "invalid token")
	}
	if err != nil {
		log.WithError(err).Error("Failed to check agent token")
		return status.Error(codes.Unavailable, "failed to check token")
	}
	return handler(srv, &regionStream{ServerStream: ss, ctx: context.WithValue(ss.Context(), regionKey{}, region)})
}

func (d *Distributor) Subscribe(stream snapshotv1.Distributor_SubscribeServer) error {
	region := stream.Context().Value(regionKey{}).(*database.Region)
	hello, err := stream.Recv()
	if err != nil {
		return err
	}
	fields := log.Fields{"region": region.Code, "node": hello.Node}
	log.WithFields(fields).WithFields(log.Fields{"applied_version": hello.AppliedVersion, "applied_purge": hello.AppliedPurge}).Info("Agent connected")
	d.report(region, hello)

	purgeStart, reset, err := d.purgeStart(hello.AppliedPurge)
	if err != nil {
		log.WithFields(fields).WithError(err).Error("Failed to read purges")
		return status.Error(codes.Unavailable, "failed to read purges")
	}
	if reset {
		if err := stream.Send(&snapshotv1.Update{Update: &snapshotv1.Update_PurgeReset{PurgeReset: &snapshotv1.PurgeReset{Seq: purgeStart}}}); err != nil {
			return err
		}
		metricUpdatesSent.WithLabelValues("purge_reset").Inc()
		log.WithFields(fields).WithFields(log.Fields{"applied_purge": hello.AppliedPurge, "seq": purgeStart}).Warn("Sent purge reset")
	}

	sub := &subscriber{regionId: region.Id, node: hello.Node, wake: make(chan struct{}, 1), purgeSent: purgeStart}
	sub.sent.Store(hello.AppliedVersion)
	sub.record(hello.AppliedVersion, hello.Ready, time.Now())
	sub.setMember(hello.PeerAddr, hello.Ready)
	sub.setCsr(hello.Csr)
	sub.setLatency(hello.Latency)
	d.mu.Lock()
	d.subscribers[sub] = struct{}{}
	metricAgents.Set(float64(len(d.subscribers)))
	d.mu.Unlock()
	d.wakeRegion(sub.regionId)
	defer func() {
		d.mu.Lock()
		delete(d.subscribers, sub)
		metricAgents.Set(float64(len(d.subscribers)))
		d.mu.Unlock()
		d.wakeRegion(sub.regionId)
		log.WithFields(fields).Info("Agent disconnected")
	}()

	errc := make(chan error, 1)
	go func() {
		for {
			r, err := stream.Recv()
			if err != nil {
				errc <- err
				return
			}
			d.report(region, r)
			sub.record(r.AppliedVersion, r.Ready, time.Now())
			if sub.setMember(r.PeerAddr, r.Ready) {
				d.wakeRegion(sub.regionId)
			}
			if sub.setCsr(r.Csr) {
				sub.wakeUp()
			}
			sub.setLatency(r.Latency)
			if r.Error != "" {
				// The edge kept r.AppliedVersion; the next version is sent from there instead of resending now.
				sub.sent.Store(r.AppliedVersion)
			}
		}
	}()

	for {
		select {
		case err := <-errc:
			return err
		case <-stream.Context().Done():
			return stream.Context().Err()
		case <-sub.wake:
			if update := d.updateFor(sub.sent.Load(), sub.regionId); update != nil {
				kind, version := "delta", update.GetDelta().GetVersion()
				if snap := update.GetSnapshot(); snap != nil {
					kind, version = "snapshot", snap.Version
				}
				if err := stream.Send(update); err != nil {
					return err
				}
				sub.sent.Store(version)
				metricUpdatesSent.WithLabelValues(kind).Inc()
				log.WithFields(fields).WithFields(log.Fields{"kind": kind, "version": version}).Info("Sent config")
			}
			if err := d.sendPurges(stream, sub, fields); err != nil {
				return err
			}
			if err := d.sendMembers(stream, sub, fields); err != nil {
				return err
			}
			if err := d.sendRouting(stream, sub, fields); err != nil {
				return err
			}
			if err := d.sendMesh(stream, sub, fields); err != nil {
				return err
			}
		}
	}
}

func (d *Distributor) wakeLocked() {
	for sub := range d.subscribers {
		select {
		case sub.wake <- struct{}{}:
		default:
		}
	}
}

func (d *Distributor) report(region *database.Region, r *snapshotv1.AgentReport) {
	if r.Error != "" {
		log.WithFields(log.Fields{
			"region":          region.Code,
			"node":            r.Node,
			"applied_version": r.AppliedVersion,
		}).WithError(errors.New(r.Error)).Error("Edge rejected config")
	}
	err := d.db.SaveNode(database.Node{
		RegionId:       region.Id,
		Name:           r.Node,
		AppliedVersion: r.AppliedVersion,
		AppliedPurge:   r.AppliedPurge,
		IsReady:        r.Ready,
		Error:          r.Error,
	})
	if err != nil {
		log.WithFields(log.Fields{"region": region.Code, "node": r.Node}).WithError(err).Error("Failed to save node report")
	}
}
