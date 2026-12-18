package regions

import (
	"cdn/pkg/database"
	"errors"
	"net/http"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/m247europe/go-core-libs/audit/auditv1"
)

func (a *Api) RegionDelete(c *gin.Context) {
	e := a.AuditEntry(c)
	e.Action = "region.delete"

	regionId := c.Param("id")
	if _, err := uuid.Parse(regionId); err != nil {
		a.LogMessage(c, http.StatusBadRequest, nil, "Invalid region ID")
		a.ReturnJson(c, http.StatusBadRequest, "Invalid region ID")
		return
	}
	e.Target = &auditv1.Target{Type: "region", Id: regionId}

	existing, err := a.Database().GetRegion(regionId)
	if errors.Is(err, database.ErrNotFound) {
		a.LogMessage(c, http.StatusNotFound, nil, "Region not found")
		a.ReturnJson(c, http.StatusNotFound, "Region not found")
		return
	}
	if err != nil {
		a.LogMessage(c, http.StatusInternalServerError, err, "Failed to get region")
		a.ReturnJson(c, http.StatusInternalServerError, "Failed to delete region, Please contact support")
		return
	}
	e.Target.Name = existing.Name
	e.Before = regionResponse(*existing)

	inUse, err := a.Database().RegionInUse(regionId)
	if err != nil {
		a.LogMessage(c, http.StatusInternalServerError, err, "Failed to check region usage")
		a.ReturnJson(c, http.StatusInternalServerError, "Failed to delete region, Please contact support")
		return
	}
	if inUse {
		a.LogMessage(c, http.StatusConflict, nil, "Region is in use")
		a.ReturnJson(c, http.StatusConflict, "Region is in use by domains, disable it instead")
		return
	}

	if err := a.Database().DeleteRegion(regionId); err != nil {
		a.LogMessage(c, http.StatusInternalServerError, err, "Failed to delete region")
		a.ReturnJson(c, http.StatusInternalServerError, "Failed to delete region, Please contact support")
		return
	}
	a.ReturnJson(c, http.StatusOK, "Region deleted")
}
