package domains

import (
	"cdn/pkg/database"
	"errors"
	"net/http"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
)

func (a *Api) DomainRegionAdd(c *gin.Context) {
	e := a.AuditEntry(c)
	e.Action = "domain.region.add"

	domain, ok := a.getDomain(c, "Failed to add region, Please contact support")
	if !ok {
		return
	}

	regionId := c.Param("regionId")
	if _, err := uuid.Parse(regionId); err != nil {
		a.LogMessage(c, http.StatusBadRequest, nil, "Invalid region ID")
		a.ReturnJson(c, http.StatusBadRequest, "Invalid region ID")
		return
	}
	region, err := a.Database().GetRegion(regionId)
	if errors.Is(err, database.ErrNotFound) {
		a.LogMessage(c, http.StatusNotFound, nil, "Region not found")
		a.ReturnJson(c, http.StatusNotFound, "Region not found")
		return
	}
	if err != nil {
		a.LogMessage(c, http.StatusInternalServerError, err, "Failed to get region")
		a.ReturnJson(c, http.StatusInternalServerError, "Failed to add region, Please contact support")
		return
	}
	if !region.IsEnabled {
		a.LogMessage(c, http.StatusBadRequest, nil, "Region is disabled")
		a.ReturnJson(c, http.StatusBadRequest, "Region is not available")
		return
	}

	regions, err := a.Database().GetDomainRegions([]string{domain.Id})
	if err != nil {
		a.LogMessage(c, http.StatusInternalServerError, err, "Failed to get domain regions")
		a.ReturnJson(c, http.StatusInternalServerError, "Failed to add region, Please contact support")
		return
	}
	e.Before = regionResponses(regions[domain.Id])

	if err := a.Database().AddDomainRegion(domain.Id, regionId); err != nil {
		a.LogMessage(c, http.StatusInternalServerError, err, "Failed to add region")
		a.ReturnJson(c, http.StatusInternalServerError, "Failed to add region, Please contact support")
		return
	}

	regions, err = a.Database().GetDomainRegions([]string{domain.Id})
	if err != nil {
		a.LogMessage(c, http.StatusInternalServerError, err, "Failed to get domain regions")
		a.ReturnJson(c, http.StatusInternalServerError, "Failed to add region, Please contact support")
		return
	}
	e.After = regionResponses(regions[domain.Id])
	a.ReturnJson(c, http.StatusOK, e.After)
}
