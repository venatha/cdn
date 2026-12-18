package zones

import (
	"cdn/pkg/database"
	"crypto/rand"
	"net/http"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/m247europe/go-core-libs/audit/auditv1"
	cdnStructs "github.com/m247europe/go-core-libs/structs/cdn"
)

func (a *Api) ZoneCreate(c *gin.Context) {
	e := a.AuditEntry(c)
	e.Action = "zone.create"

	accountName, ok := a.ResolveAccountName(c)
	if !ok {
		a.LogMessage(c, http.StatusInternalServerError, nil, "Failed to resolve account name")
		a.ReturnJson(c, http.StatusInternalServerError, "Failed to get account")
		return
	}
	e.Account = accountName

	var request cdnStructs.ZoneCreateRequest
	err := c.ShouldBindJSON(&request)
	if err != nil {
		a.LogMessage(c, http.StatusBadRequest, err, "Failed to decode JSON body")
		a.ReturnJson(c, http.StatusBadRequest, "Failed to decode JSON body")
		return
	}

	name, err := normaliseZoneName(request.Name)
	if err != nil {
		a.LogMessage(c, http.StatusBadRequest, err, "Invalid zone name")
		a.ReturnJson(c, http.StatusBadRequest, err.Error())
		return
	}

	exists, err := a.Database().ZoneExists(accountName, name)
	if err != nil {
		a.LogMessage(c, http.StatusInternalServerError, err, "Failed to check zone")
		a.ReturnJson(c, http.StatusInternalServerError, "Failed to create zone, Please contact support")
		return
	}
	if exists {
		a.LogMessage(c, http.StatusConflict, nil, "Zone already exists")
		a.ReturnJson(c, http.StatusConflict, "Zone already exists on this account")
		return
	}

	zone := database.Zone{
		Id:          uuid.New().String(),
		AccountName: accountName,
		Name:        name,
		Token:       "m247-cdn-verification=" + rand.Text(),
		Status:      database.ZonePending,
	}
	e.Target = &auditv1.Target{Type: "zone", Id: zone.Id, Name: zone.Name}
	if err := a.Database().CreateZone(&zone); err != nil {
		a.LogMessage(c, http.StatusInternalServerError, err, "Failed to create zone")
		a.ReturnJson(c, http.StatusInternalServerError, "Failed to create zone, Please contact support")
		return
	}
	e.After = zoneResponse(zone)
	a.ReturnJsonCreated(c, "/zones", zone.Id)
}
