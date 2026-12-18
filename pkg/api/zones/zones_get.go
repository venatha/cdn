package zones

import (
	"net/http"
	"strconv"

	"github.com/gin-gonic/gin"
	coreStructs "github.com/m247europe/go-core-libs/structs"
	cdnStructs "github.com/m247europe/go-core-libs/structs/cdn"
)

func (a *Api) ZonesGet(c *gin.Context) {
	var response coreStructs.BaseMultiSelectResponse[[]cdnStructs.ZoneResponse]

	accountName, ok := a.ResolveAccountName(c)
	if !ok {
		a.LogMessage(c, http.StatusInternalServerError, nil, "Failed to resolve account name")
		a.ReturnJson(c, http.StatusInternalServerError, "Failed to get account")
		return
	}

	page := c.DefaultQuery("page", "1")
	pageInt, err := strconv.Atoi(page)
	if err != nil || pageInt < 1 {
		a.LogMessage(c, http.StatusBadRequest, err, "Invalid page number")
		a.ReturnJson(c, http.StatusBadRequest, "Invalid page number")
		return
	}

	limit := c.DefaultQuery("limit", "25")
	limitInt, err := strconv.Atoi(limit)
	if err != nil || limitInt < 1 {
		a.LogMessage(c, http.StatusBadRequest, err, "Invalid limit")
		a.ReturnJson(c, http.StatusBadRequest, "Invalid limit")
		return
	}

	zones, count, err := a.Database().GetZones(accountName, limitInt, pageInt)
	if err != nil {
		a.LogMessage(c, http.StatusInternalServerError, err, "Failed to get zones")
		a.ReturnJson(c, http.StatusInternalServerError, "Failed to get zones, Please contact support")
		return
	}

	response.Count = count
	response.Limit = limitInt
	response.Results = []cdnStructs.ZoneResponse{}
	for _, zone := range zones {
		response.Results = append(response.Results, zoneResponse(zone))
	}
	a.ReturnJson(c, http.StatusOK, response)
}
