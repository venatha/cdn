package domains

import (
	"net/http"

	"github.com/gin-gonic/gin"
	cdnStructs "github.com/m247europe/go-core-libs/structs/cdn"
)

func (a *Api) DomainUpdate(c *gin.Context) {
	e := a.AuditEntry(c)
	e.Action = "domain.update"

	domain, ok := a.getDomain(c, "Failed to update domain, Please contact support")
	if !ok {
		return
	}

	var request cdnStructs.DomainUpdateRequest
	err := c.ShouldBindJSON(&request)
	if err != nil {
		a.LogMessage(c, http.StatusBadRequest, err, "Failed to decode JSON body")
		a.ReturnJson(c, http.StatusBadRequest, "Failed to decode JSON body")
		return
	}

	origin, err := validateOrigin(request.Origin)
	if err != nil {
		a.LogMessage(c, http.StatusBadRequest, err, "Invalid origin")
		a.ReturnJson(c, http.StatusBadRequest, err.Error())
		return
	}

	before, err := a.domainResponse(*domain)
	if err != nil {
		a.LogMessage(c, http.StatusInternalServerError, err, "Failed to get domain details")
		a.ReturnJson(c, http.StatusInternalServerError, "Failed to update domain, Please contact support")
		return
	}
	e.Before = before

	domain.OriginUrl = origin.Url
	domain.OriginHostHeader = origin.HostHeader
	domain.OriginSkipVerify = origin.SkipVerify
	if err := a.Database().UpdateDomain(&domain.Domain); err != nil {
		a.LogMessage(c, http.StatusInternalServerError, err, "Failed to update domain")
		a.ReturnJson(c, http.StatusInternalServerError, "Failed to update domain, Please contact support")
		return
	}

	after, err := a.domainResponse(*domain)
	if err != nil {
		a.LogMessage(c, http.StatusInternalServerError, err, "Failed to get domain details")
		a.ReturnJson(c, http.StatusInternalServerError, "Failed to update domain, Please contact support")
		return
	}
	e.After = after
	a.ReturnJson(c, http.StatusOK, after)
}
