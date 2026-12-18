package zones

import (
	"cdn/pkg/database"
	"errors"
	"net/http"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
)

func (a *Api) ZoneGet(c *gin.Context) {
	zoneId := c.Param("id")
	if _, err := uuid.Parse(zoneId); err != nil {
		a.LogMessage(c, http.StatusBadRequest, nil, "Invalid zone ID")
		a.ReturnJson(c, http.StatusBadRequest, "Invalid zone ID")
		return
	}

	accountName, ok := a.ResolveAccountName(c)
	if !ok {
		a.LogMessage(c, http.StatusInternalServerError, nil, "Failed to resolve account name")
		a.ReturnJson(c, http.StatusInternalServerError, "Failed to get account")
		return
	}

	zone, err := a.Database().GetZone(accountName, zoneId)
	if errors.Is(err, database.ErrNotFound) {
		a.LogMessage(c, http.StatusNotFound, nil, "Zone not found")
		a.ReturnJson(c, http.StatusNotFound, "Zone not found")
		return
	}
	if err != nil {
		a.LogMessage(c, http.StatusInternalServerError, err, "Failed to get zone")
		a.ReturnJson(c, http.StatusInternalServerError, "Failed to get zone, Please contact support")
		return
	}
	a.ReturnJson(c, http.StatusOK, zoneResponse(*zone))
}
