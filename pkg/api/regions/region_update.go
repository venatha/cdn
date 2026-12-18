package regions

import (
	"cdn/pkg/database"
	"errors"
	"net/http"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/m247europe/go-core-libs/audit/auditv1"
	cdnStructs "github.com/m247europe/go-core-libs/structs/cdn"
)

func (a *Api) RegionUpdate(c *gin.Context) {
	e := a.AuditEntry(c)
	e.Action = "region.update"

	regionId := c.Param("id")
	if _, err := uuid.Parse(regionId); err != nil {
		a.LogMessage(c, http.StatusBadRequest, nil, "Invalid region ID")
		a.ReturnJson(c, http.StatusBadRequest, "Invalid region ID")
		return
	}
	e.Target = &auditv1.Target{Type: "region", Id: regionId}

	var request cdnStructs.RegionRequest
	err := c.ShouldBindJSON(&request)
	if err != nil {
		a.LogMessage(c, http.StatusBadRequest, err, "Failed to decode JSON body")
		a.ReturnJson(c, http.StatusBadRequest, "Failed to decode JSON body")
		return
	}

	if err := validateRegion(request); err != nil {
		a.LogMessage(c, http.StatusBadRequest, err, "Invalid region")
		a.ReturnJson(c, http.StatusBadRequest, err.Error())
		return
	}

	existing, err := a.Database().GetRegion(regionId)
	if errors.Is(err, database.ErrNotFound) {
		a.LogMessage(c, http.StatusNotFound, nil, "Region not found")
		a.ReturnJson(c, http.StatusNotFound, "Region not found")
		return
	}
	if err != nil {
		a.LogMessage(c, http.StatusInternalServerError, err, "Failed to get region")
		a.ReturnJson(c, http.StatusInternalServerError, "Failed to update region, Please contact support")
		return
	}
	e.Target.Name = existing.Name
	e.Before = regionResponse(*existing)

	other, err := a.Database().GetRegionByCode(request.Code)
	if err == nil && other.Id != regionId {
		a.LogMessage(c, http.StatusConflict, nil, "Region code already exists")
		a.ReturnJson(c, http.StatusConflict, "Region code already exists")
		return
	}
	if err != nil && !errors.Is(err, database.ErrNotFound) {
		a.LogMessage(c, http.StatusInternalServerError, err, "Failed to get region")
		a.ReturnJson(c, http.StatusInternalServerError, "Failed to update region, Please contact support")
		return
	}

	region := regionFor(regionId, request)
	region.TokenHash = existing.TokenHash
	if err := a.Database().UpdateRegion(&region); err != nil {
		a.LogMessage(c, http.StatusInternalServerError, err, "Failed to update region")
		a.ReturnJson(c, http.StatusInternalServerError, "Failed to update region, Please contact support")
		return
	}
	e.After = regionResponse(region)
	a.ReturnJson(c, http.StatusOK, e.After)
}
