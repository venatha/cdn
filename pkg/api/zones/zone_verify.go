package zones

import (
	"cdn/pkg/database"
	"errors"
	"net/http"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/m247europe/go-core-libs/audit/auditv1"
)

func (a *Api) ZoneVerify(c *gin.Context) {
	e := a.AuditEntry(c)
	e.Action = "zone.verify"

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
		a.ReturnJson(c, http.StatusInternalServerError, "Failed to verify zone, Please contact support")
		return
	}
	e.Target.Name = zone.Name
	e.Before = zoneResponse(*zone)

	if err := a.Verifier().Verify(zone); err != nil {
		a.LogMessage(c, http.StatusInternalServerError, err, "Failed to verify zone")
		a.ReturnJson(c, http.StatusInternalServerError, "Failed to verify zone, Please contact support")
		return
	}
	e.After = zoneResponse(*zone)
	a.ReturnJson(c, http.StatusOK, e.After)
}
