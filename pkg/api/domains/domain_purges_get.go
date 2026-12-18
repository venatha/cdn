package domains

import (
	"net/http"
	"strconv"

	"github.com/gin-gonic/gin"
	coreStructs "github.com/m247europe/go-core-libs/structs"
	cdnStructs "github.com/m247europe/go-core-libs/structs/cdn"
)

func (a *Api) DomainPurgesGet(c *gin.Context) {
	var response coreStructs.BaseMultiSelectResponse[[]cdnStructs.PurgeResponse]

	domain, ok := a.getDomain(c, "Failed to get purges, Please contact support")
	if !ok {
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

	purges, count, err := a.Database().GetPurges(domain.Id, limitInt, pageInt)
	if err != nil {
		a.LogMessage(c, http.StatusInternalServerError, err, "Failed to get purges")
		a.ReturnJson(c, http.StatusInternalServerError, "Failed to get purges, Please contact support")
		return
	}

	response.Count = count
	response.Limit = limitInt
	response.Results = []cdnStructs.PurgeResponse{}
	for _, purge := range purges {
		response.Results = append(response.Results, purgeResponse(purge))
	}
	a.ReturnJson(c, http.StatusOK, response)
}
