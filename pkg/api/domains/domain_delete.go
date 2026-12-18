package domains

import (
	"net/http"

	"github.com/gin-gonic/gin"
)

func (a *Api) DomainDelete(c *gin.Context) {
	e := a.AuditEntry(c)
	e.Action = "domain.delete"

	domain, ok := a.getDomain(c, "Failed to delete domain, Please contact support")
	if !ok {
		return
	}

	before, err := a.domainResponse(*domain)
	if err != nil {
		a.LogMessage(c, http.StatusInternalServerError, err, "Failed to get domain details")
		a.ReturnJson(c, http.StatusInternalServerError, "Failed to delete domain, Please contact support")
		return
	}
	e.Before = before

	if err := a.Database().DeleteDomain(domain.Id); err != nil {
		a.LogMessage(c, http.StatusInternalServerError, err, "Failed to delete domain")
		a.ReturnJson(c, http.StatusInternalServerError, "Failed to delete domain, Please contact support")
		return
	}
	a.ReturnJson(c, http.StatusOK, "Domain deleted")
}
