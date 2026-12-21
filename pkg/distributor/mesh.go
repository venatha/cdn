package distributor

import (
	"bytes"
	"cdn/pkg/snapshot/snapshotv1"

	log "github.com/sirupsen/logrus"
)

func (s *subscriber) setCsr(csr []byte) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	changed := !bytes.Equal(s.csr, csr)
	s.csr = csr
	return changed
}

func (s *subscriber) wakeUp() {
	select {
	case s.wake <- struct{}{}:
	default:
	}
}

// sendMesh sends the CA bundle when it changes and signs the node's certificate request once.
// The certificate's identity is the token's region and the node's reported name.
func (d *Distributor) sendMesh(stream snapshotv1.Distributor_SubscribeServer, sub *subscriber, fields log.Fields) error {
	d.mu.RLock()
	ca := d.ca
	d.mu.RUnlock()
	if ca == nil {
		return nil
	}

	sub.mu.Lock()
	csr := sub.csr
	sub.mu.Unlock()

	m := &snapshotv1.Mesh{}
	if !bytes.Equal(ca.Bundle(), sub.caSent) {
		m.CaPem = ca.Bundle()
	}
	if csr != nil && !bytes.Equal(csr, sub.csrSigned) {
		cert, err := ca.Sign(csr, sub.regionId, sub.node)
		if err != nil {
			log.WithFields(fields).WithError(err).Error("Failed to sign mesh certificate")
		} else {
			m.CaPem, m.CertPem = ca.Bundle(), cert
		}
		sub.csrSigned = csr
	}
	if m.CaPem == nil {
		return nil
	}

	if err := stream.Send(&snapshotv1.Update{Update: &snapshotv1.Update_Mesh{Mesh: m}}); err != nil {
		return err
	}
	sub.caSent = m.CaPem
	metricUpdatesSent.WithLabelValues("mesh").Inc()
	log.WithFields(fields).WithFields(log.Fields{"certificate": m.CertPem != nil}).Info("Sent mesh")
	return nil
}
