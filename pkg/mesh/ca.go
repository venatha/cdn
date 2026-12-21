package mesh

import (
	"crypto"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"math/big"
	"net/url"
	"os"
	"time"
)

const certLifetime = 7 * 24 * time.Hour

// CA signs node certificates. The first certificate in the bundle is the signer; the rest stay trusted while a CA is replaced.
type CA struct {
	cert   *x509.Certificate
	key    crypto.Signer
	bundle []byte
}

func LoadCA(certFile, keyFile string) (*CA, error) {
	bundle, err := os.ReadFile(certFile)
	if err != nil {
		return nil, err
	}
	keyPem, err := os.ReadFile(keyFile)
	if err != nil {
		return nil, err
	}
	pair, err := tls.X509KeyPair(bundle, keyPem)
	if err != nil {
		return nil, err
	}
	cert, err := x509.ParseCertificate(pair.Certificate[0])
	if err != nil {
		return nil, err
	}
	if !cert.IsCA {
		return nil, errors.New("first certificate is not a CA")
	}
	key, ok := pair.PrivateKey.(crypto.Signer)
	if !ok {
		return nil, errors.New("unsupported CA key")
	}
	return &CA{cert: cert, key: key, bundle: bundle}, nil
}

func (ca *CA) Bundle() []byte {
	return ca.bundle
}

// Sign issues a certificate for the key in csr. The identity comes from the caller, never from the request.
func (ca *CA) Sign(csr []byte, regionId, node string) ([]byte, error) {
	req, err := x509.ParseCertificateRequest(csr)
	if err != nil {
		return nil, err
	}
	if err := req.CheckSignature(); err != nil {
		return nil, err
	}
	serial, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 128))
	if err != nil {
		return nil, err
	}

	now := time.Now()
	tmpl := &x509.Certificate{
		SerialNumber: serial,
		Subject:      pkix.Name{CommonName: node},
		URIs:         []*url.URL{identity(regionId, node)},
		NotBefore:    now.Add(-5 * time.Minute),
		NotAfter:     now.Add(certLifetime),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, ca.cert, req.PublicKey, ca.key)
	if err != nil {
		return nil, err
	}
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), nil
}

// identity is the certificate's URI SAN: cdn://<region id>/<node name>.
func identity(regionId, node string) *url.URL {
	return &url.URL{Scheme: "cdn", Host: regionId, Path: "/" + node}
}

func regionOf(cert *x509.Certificate) string {
	for _, u := range cert.URIs {
		if u.Scheme == "cdn" {
			return u.Host
		}
	}
	return ""
}
