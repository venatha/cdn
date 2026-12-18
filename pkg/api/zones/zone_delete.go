package zones

import (
	"cdn/pkg/database"
	"errors"
	"net/http"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/m247europe/go-core-libs/audit/auditv1"
)

func (a *Api) ZoneDelete(c *gin.Context) {
	e := a.AuditEntry(c)
	e.Action = "zone.delete"

	zoneId := c.Param("id")
	if _, err := uuid.Parse(zoneId); err != nil {
		a.LogMessage(c, http.StatusBadRequest, nil, "Invalid zone ID")
		a.ReturnJson(c, http.StatusBadRequest, "Invalid zone ID")
		return
	}
	e.Target = &auditv1.Target{Type: "zone", Id: zoneId}

	accountName, ok := a.ResolveAccountName(c)
	if !ok {
		a.LogMessage(c, http.StatusInternalServerError, nil, "Failed to resolve account name")
		a.ReturnJson(c, http.StatusInternalServerError, "Failed to get account")
		return
	}
	e.Account = accountName

	zone, err := a.Database().GetZone(accountName, zoneId)
	if errors.Is(err, database.ErrNotFound) {
		a.LogMessage(c, http.StatusNotFound, nil, "Zone not found")
		a.ReturnJson(c, http.StatusNotFound, "Zone not found")
		return
	}
	if err != nil {
		a.LogMessage(c, http.StatusInternalServerError, err, "Failed to get zone")
		a.ReturnJson(c, http.StatusInternalServerError, "Failed to delete zone, Please contact support")
		return
	}
	e.Target.Name = zone.Name
	e.Before = zoneResponse(*zone)

	hasDomains, err := a.Database().ZoneHasDomains(zoneId)
	if err != nil {
		a.LogMessage(c, http.StatusInternalServerError, err, "Failed to check zone domains")
		a.ReturnJson(c, http.StatusInternalServerError, "Failed to delete zone, Please contact support")
		return
	}
	if hasDomains {
		a.LogMessage(c, http.StatusConflict, nil, "Zone has domains")
		a.ReturnJson(c, http.StatusConflict, "Zone has domains, delete them first")
		return
	}

	if err := a.Database().DeleteZone(zoneId); err != nil {
		a.LogMessage(c, http.StatusInternalServerError, err, "Failed to delete zone")
		a.ReturnJson(c, http.StatusInternalServerError, "Failed to delete zone, Please contact support")
		return
	}
	a.ReturnJson(c, http.StatusOK, "Zone deleted")
}
