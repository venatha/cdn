package domains

import (
	"cdn/pkg/database"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"net/http"
	"strings"
	"time"

	"github.com/fernet/fernet-go"
	"github.com/gin-gonic/gin"
	cdnStructs "github.com/m247europe/go-core-libs/structs/cdn"
)

const maxPemBytes = 64 << 10

func (a *Api) DomainCertificateUpdate(c *gin.Context) {
	e := a.AuditEntry(c)
	e.Action = "domain.certificate.update"

	domain, ok := a.getDomain(c, "Failed to save certificate, Please contact support")
	if !ok {
		return
	}

	var request cdnStructs.CertificateRequest
	err := c.ShouldBindJSON(&request)
	if err != nil {
		a.LogMessage(c, http.StatusBadRequest, err, "Failed to decode JSON body")
		a.ReturnJson(c, http.StatusBadRequest, "Failed to decode JSON body")
		return
	}

	leaf, err := checkCertificate(domain.Hostname, request)
	if err != nil {
		a.LogMessage(c, http.StatusBadRequest, err, "Invalid certificate")
		a.ReturnJson(c, http.StatusBadRequest, err.Error())
		return
	}

	keys := fernet.MustDecodeKeys(a.GetConfig().Api.EncryptionKey)
	encrypted, err := fernet.EncryptAndSign([]byte(request.KeyPem), keys[0])
	if err != nil {
		a.LogMessage(c, http.StatusInternalServerError, err, "Failed to encrypt key")
		a.ReturnJson(c, http.StatusInternalServerError, "Failed to save certificate, Please contact support")
		return
	}

	if existing, err := a.Database().GetCertificate(domain.Id); err == nil {
		e.Before = certificateResponse(*existing)
	} else if !errors.Is(err, database.ErrNotFound) {
		a.LogMessage(c, http.StatusInternalServerError, err, "Failed to get certificate")
		a.ReturnJson(c, http.StatusInternalServerError, "Failed to save certificate, Please contact support")
		return
	}

	issuer := leaf.Issuer.String()
	if len(issuer) > 500 {
		issuer = issuer[:500]
	}
	cert := database.Certificate{
		DomainId:     domain.Id,
		CertPem:      request.CertPem,
		KeyEncrypted: string(encrypted),
		Issuer:       issuer,
		Sans:         leaf.DNSNames,
		NotAfter:     leaf.NotAfter,
	}
	if err := a.Database().SaveCertificate(&cert); err != nil {
		a.LogMessage(c, http.StatusInternalServerError, err, "Failed to save certificate")
		a.ReturnJson(c, http.StatusInternalServerError, "Failed to save certificate, Please contact support")
		return
	}
	e.After = certificateResponse(cert)
	a.ReturnJson(c, http.StatusOK, e.After)
}

func checkCertificate(hostname string, request cdnStructs.CertificateRequest) (*x509.Certificate, error) {
	if len(request.CertPem) > maxPemBytes || len(request.KeyPem) > maxPemBytes {
		return nil, errors.New("certificate or key is too large")
	}
	pair, err := tls.X509KeyPair([]byte(request.CertPem), []byte(request.KeyPem))
	if err != nil {
		return nil, errors.New("certificate and key are invalid or don't match")
	}
	leaf := pair.Leaf
	if leaf == nil {
		if leaf, err = x509.ParseCertificate(pair.Certificate[0]); err != nil {
			return nil, errors.New("certificate is invalid")
		}
	}

	now := time.Now()
	if now.After(leaf.NotAfter) {
		return nil, errors.New("certificate has expired")
	}
	if now.Before(leaf.NotBefore) {
		return nil, errors.New("certificate is not valid yet")
	}

	check := hostname
	if name, ok := strings.CutPrefix(hostname, "*."); ok {
		check = "wildcard-check." + name
	}
	if err := leaf.VerifyHostname(check); err != nil {
		return nil, errors.New("certificate does not cover " + hostname)
	}
	return leaf, nil
}
