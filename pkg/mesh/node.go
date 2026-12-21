package mesh

import (
	"bytes"
	"cdn/pkg/snapshot/snapshotv1"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"fmt"
	"sync"
	"time"

	log "github.com/sirupsen/logrus"
)

const checkInterval = time.Minute

var errNoCertificate = errors.New("no mesh certificate")

// State is what the edge saves to disk; the store encrypts the key.
type State struct {
	CaPem   []byte `json:"ca_pem"`
	CertPem []byte `json:"cert_pem"`
	KeyPem  []byte `json:"key_pem"`
}

// Node holds this node's mesh certificate. It asks for a new one when it has none, it is past half its life,
// or it was not signed by the current CA, keeping the pending key in memory until the distributor answers.
type Node struct {
	mu      sync.Mutex
	caPem   []byte
	pool    *x509.CertPool
	signer  *x509.Certificate
	state   State
	cert    *tls.Certificate
	pending *ecdsa.PrivateKey
	csr     []byte
}

func NewNode() *Node {
	return &Node{}
}

func (n *Node) Load(st State) error {
	n.mu.Lock()
	defer n.mu.Unlock()
	if err := n.setCaLocked(st.CaPem); err != nil {
		return err
	}
	cert, err := tls.X509KeyPair(st.CertPem, st.KeyPem)
	if err != nil {
		return err
	}
	n.cert, n.state = &cert, st
	return nil
}

// Apply takes a new CA bundle and, if it matches the pending key, a new certificate. It returns the state to save when anything changed.
func (n *Node) Apply(m *snapshotv1.Mesh) (State, bool, error) {
	n.mu.Lock()
	defer n.mu.Unlock()

	changed := false
	if len(m.CaPem) > 0 && !bytes.Equal(m.CaPem, n.caPem) {
		if err := n.setCaLocked(m.CaPem); err != nil {
			return State{}, false, err
		}
		n.state.CaPem = m.CaPem
		changed = true
	}
	if len(m.CertPem) > 0 {
		if n.pending == nil {
			return State{}, false, errors.New("certificate received without a pending request")
		}
		der, err := x509.MarshalECPrivateKey(n.pending)
		if err != nil {
			return State{}, false, err
		}
		keyPem := pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: der})
		cert, err := tls.X509KeyPair(m.CertPem, keyPem)
		if err != nil {
			return State{}, false, err
		}
		n.cert, n.pending, n.csr = &cert, nil, nil
		n.state.CertPem, n.state.KeyPem = m.CertPem, keyPem
		changed = true
	}
	return n.state, changed, nil
}

func (n *Node) setCaLocked(caPem []byte) error {
	pool := x509.NewCertPool()
	block, _ := pem.Decode(caPem)
	if block == nil || !pool.AppendCertsFromPEM(caPem) {
		return errors.New("invalid CA bundle")
	}
	signer, err := x509.ParseCertificate(block.Bytes)
	if err != nil {
		return err
	}
	n.caPem, n.pool, n.signer = caPem, pool, signer
	return nil
}

// Csr returns a certificate request while this node needs a certificate, and nil otherwise.
func (n *Node) Csr() []byte {
	n.mu.Lock()
	defer n.mu.Unlock()
	if !n.renewLocked() {
		return nil
	}
	if n.csr != nil {
		return n.csr
	}

	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err == nil {
		n.csr, err = x509.CreateCertificateRequest(rand.Reader, &x509.CertificateRequest{}, key)
	}
	if err != nil {
		log.WithError(err).Error("Failed to create mesh certificate request")
		return nil
	}
	n.pending = key
	return n.csr
}

func (n *Node) renewLocked() bool {
	if n.cert == nil {
		return true
	}
	leaf := n.cert.Leaf
	half := leaf.NotBefore.Add(leaf.NotAfter.Sub(leaf.NotBefore) / 2)
	return time.Now().After(half) || n.signer == nil || leaf.CheckSignatureFrom(n.signer) != nil
}

// Ready reports whether this node has a valid certificate its peers trust.
func (n *Node) Ready() bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.readyLocked()
}

func (n *Node) readyLocked() bool {
	return n.cert != nil && n.pool != nil && n.verifyLocked(n.cert.Leaf) == nil
}

func (n *Node) verifyLocked(cert *x509.Certificate) error {
	_, err := cert.Verify(x509.VerifyOptions{Roots: n.pool, KeyUsages: []x509.ExtKeyUsage{x509.ExtKeyUsageAny}})
	return err
}

// Watch calls changed when the certificate becomes ready, expires or needs renewing, so the edge reports it.
func (n *Node) Watch(changed func()) {
	last := ""
	for {
		n.mu.Lock()
		ready, renew := n.readyLocked(), n.renewLocked()
		if n.cert != nil {
			metricCertExpiry.Set(time.Until(n.cert.Leaf.NotAfter).Seconds())
		}
		n.mu.Unlock()

		if state := fmt.Sprint(ready, renew); state != last {
			if ready {
				log.WithFields(log.Fields{"renew": renew}).Info("Mesh certificate valid")
			} else {
				log.Warn("No valid mesh certificate, serving every key from this node")
			}
			last = state
			changed()
		}
		time.Sleep(checkInterval)
	}
}

// ServerTLS and ClientTLS only accept peers with a certificate from the mesh CA, and with sameRegion only from this node's region.
func (n *Node) ServerTLS(sameRegion bool) *tls.Config {
	return &tls.Config{
		MinVersion:       tls.VersionTLS13,
		GetCertificate:   func(*tls.ClientHelloInfo) (*tls.Certificate, error) { return n.current() },
		ClientAuth:       tls.RequireAnyClientCert,
		VerifyConnection: n.verifier(sameRegion),
	}
}

func (n *Node) ClientTLS(sameRegion bool) *tls.Config {
	return &tls.Config{
		MinVersion:           tls.VersionTLS13,
		GetClientCertificate: func(*tls.CertificateRequestInfo) (*tls.Certificate, error) { return n.current() },
		// Peers are dialled by IP and identified by their URI SAN, checked in verifier instead of by hostname.
		InsecureSkipVerify: true,
		VerifyConnection:   n.verifier(sameRegion),
	}
}

func (n *Node) current() (*tls.Certificate, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.cert == nil {
		return nil, errNoCertificate
	}
	return n.cert, nil
}

func (n *Node) verifier(sameRegion bool) func(tls.ConnectionState) error {
	return func(cs tls.ConnectionState) error {
		if len(cs.PeerCertificates) == 0 {
			return errors.New("peer sent no certificate")
		}
		n.mu.Lock()
		defer n.mu.Unlock()
		if !n.readyLocked() {
			return errNoCertificate
		}
		peer := cs.PeerCertificates[0]
		if err := n.verifyLocked(peer); err != nil {
			return err
		}
		if region := regionOf(peer); sameRegion && region != regionOf(n.cert.Leaf) {
			return fmt.Errorf("peer certificate is for region %q", region)
		}
		return nil
	}
}
