package domains

import (
	"net/http"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
)

func (a *Api) DomainRegionRemove(c *gin.Context) {
	e := a.AuditEntry(c)
	e.Action = "domain.region.remove"

	domain, ok := a.getDomain(c, "Failed to remove region, Please contact support")
	if !ok {
		return
	}

	regionId := c.Param("regionId")
	if _, err := uuid.Parse(regionId); err != nil {
		a.LogMessage(c, http.StatusBadRequest, nil, "Invalid region ID")
		a.ReturnJson(c, http.StatusBadRequest, "Invalid region ID")
		return
	}

	regions, err := a.Database().GetDomainRegions([]string{domain.Id})
	if err != nil {
		a.LogMessage(c, http.StatusInternalServerError, err, "Failed to get domain regions")
		a.ReturnJson(c, http.StatusInternalServerError, "Failed to remove region, Please contact support")
		return
	}
	found := false
	for _, r := range regions[domain.Id] {
		found = found || r.Id == regionId
	}
	if !found {
		a.LogMessage(c, http.StatusNotFound, nil, "Region not on domain")
		a.ReturnJson(c, http.StatusNotFound, "Region is not on this domain")
		return
	}
	e.Before = regionResponses(regions[domain.Id])

	if err := a.Database().RemoveDomainRegion(domain.Id, regionId); err != nil {
		a.LogMessage(c, http.StatusInternalServerError, err, "Failed to remove region")
		a.ReturnJson(c, http.StatusInternalServerError, "Failed to remove region, Please contact support")
		return
	}

	regions, err = a.Database().GetDomainRegions([]string{domain.Id})
	if err != nil {
		a.LogMessage(c, http.StatusInternalServerError, err, "Failed to get domain regions")
		a.ReturnJson(c, http.StatusInternalServerError, "Failed to remove region, Please contact support")
		return
	}
	e.After = regionResponses(regions[domain.Id])
	a.ReturnJson(c, http.StatusOK, e.After)
}
