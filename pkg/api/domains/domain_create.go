package domains

import (
	"cdn/pkg/database"
	"errors"
	"net/http"
	"slices"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/m247europe/go-core-libs/audit/auditv1"
	cdnStructs "github.com/m247europe/go-core-libs/structs/cdn"
)

func (a *Api) DomainCreate(c *gin.Context) {
	e := a.AuditEntry(c)
	e.Action = "domain.create"

	accountName, ok := a.ResolveAccountName(c)
	if !ok {
		a.LogMessage(c, http.StatusInternalServerError, nil, "Failed to resolve account name")
		a.ReturnJson(c, http.StatusInternalServerError, "Failed to get account")
		return
	}
	e.Account = accountName

	var request cdnStructs.DomainCreateRequest
	err := c.ShouldBindJSON(&request)
	if err != nil {
		a.LogMessage(c, http.StatusBadRequest, err, "Failed to decode JSON body")
		a.ReturnJson(c, http.StatusBadRequest, "Failed to decode JSON body")
		return
	}

	hostname, zoneName, err := normaliseHostname(request.Hostname)
	if err != nil {
		a.LogMessage(c, http.StatusBadRequest, err, "Invalid hostname")
		a.ReturnJson(c, http.StatusBadRequest, err.Error())
		return
	}
	origin, err := validateOrigin(request.Origin)
	if err != nil {
		a.LogMessage(c, http.StatusBadRequest, err, "Invalid origin")
		a.ReturnJson(c, http.StatusBadRequest, err.Error())
		return
	}

	zone, err := a.Database().GetZoneByName(accountName, zoneName)
	if errors.Is(err, database.ErrNotFound) {
		a.LogMessage(c, http.StatusBadRequest, nil, "Zone not found for hostname")
		a.ReturnJson(c, http.StatusBadRequest, "Add and verify the zone "+zoneName+" first")
		return
	}
	if err != nil {
		a.LogMessage(c, http.StatusInternalServerError, err, "Failed to get zone")
		a.ReturnJson(c, http.StatusInternalServerError, "Failed to create domain, Please contact support")
		return
	}
	if zone.Status != database.ZoneVerified && zone.Status != database.ZoneFailing {
		a.LogMessage(c, http.StatusBadRequest, nil, "Zone not verified")
		a.ReturnJson(c, http.StatusBadRequest, "The zone "+zoneName+" is "+zone.Status+", it must be verified first")
		return
	}

	var regionIds []string
	for _, regionId := range request.RegionIds {
		if slices.Contains(regionIds, regionId) {
			continue
		}
		if _, err := uuid.Parse(regionId); err != nil {
			a.LogMessage(c, http.StatusBadRequest, nil, "Invalid region ID")
			a.ReturnJson(c, http.StatusBadRequest, "Invalid region ID")
			return
		}
		region, err := a.Database().GetRegion(regionId)
		if errors.Is(err, database.ErrNotFound) || (err == nil && !region.IsEnabled) {
			a.LogMessage(c, http.StatusBadRequest, nil, "Region not available")
			a.ReturnJson(c, http.StatusBadRequest, "Region "+regionId+" is not available")
			return
		}
		if err != nil {
			a.LogMessage(c, http.StatusInternalServerError, err, "Failed to get region")
			a.ReturnJson(c, http.StatusInternalServerError, "Failed to create domain, Please contact support")
			return
		}
		regionIds = append(regionIds, regionId)
	}

	exists, err := a.Database().HostnameExists(hostname)
	if err != nil {
		a.LogMessage(c, http.StatusInternalServerError, err, "Failed to check hostname")
		a.ReturnJson(c, http.StatusInternalServerError, "Failed to create domain, Please contact support")
		return
	}
	if exists {
		a.LogMessage(c, http.StatusConflict, nil, "Hostname already exists")
		a.ReturnJson(c, http.StatusConflict, "Hostname already exists")
		return
	}

	domain := database.Domain{
		Id:               uuid.New().String(),
		AccountName:      accountName,
		ZoneId:           zone.Id,
		Hostname:         hostname,
		OriginUrl:        origin.Url,
		OriginHostHeader: origin.HostHeader,
		OriginSkipVerify: origin.SkipVerify,
		CacheEnabled:     true,
		CacheExtensions:  []string{},
	}
	e.Target = &auditv1.Target{Type: "domain", Id: domain.Id, Name: domain.Hostname}
	if err := a.Database().CreateDomain(&domain, regionIds); err != nil {
		a.LogMessage(c, http.StatusInternalServerError, err, "Failed to create domain")
		a.ReturnJson(c, http.StatusInternalServerError, "Failed to create domain, Please contact support")
		return
	}

	created, err := a.Database().GetDomain(accountName, domain.Id)
	if err == nil {
		if response, err := a.domainResponse(*created); err == nil {
			e.After = response
		}
	}
	a.ReturnJsonCreated(c, "/domains", domain.Id)
}
