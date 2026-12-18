package domains

import (
	"cdn/pkg/database"
	"errors"
	"net/http"

	"github.com/gin-gonic/gin"
)

func (a *Api) DomainCertificateDelete(c *gin.Context) {
	e := a.AuditEntry(c)
	e.Action = "domain.certificate.delete"

	domain, ok := a.getDomain(c, "Failed to delete certificate, Please contact support")
	if !ok {
		return
	}

	cert, err := a.Database().GetCertificate(domain.Id)
	if errors.Is(err, database.ErrNotFound) {
		a.LogMessage(c, http.StatusNotFound, nil, "Certificate not found")
		a.ReturnJson(c, http.StatusNotFound, "No certificate uploaded")
		return
	}
	if err != nil {
		a.LogMessage(c, http.StatusInternalServerError, err, "Failed to get certificate")
		a.ReturnJson(c, http.StatusInternalServerError, "Failed to delete certificate, Please contact support")
		return
	}
	e.Before = certificateResponse(*cert)

	if err := a.Database().DeleteCertificate(domain.Id); err != nil {
		a.LogMessage(c, http.StatusInternalServerError, err, "Failed to delete certificate")
		a.ReturnJson(c, http.StatusInternalServerError, "Failed to delete certificate, Please contact support")
		return
	}
	a.ReturnJson(c, http.StatusOK, "Certificate deleted")
}
