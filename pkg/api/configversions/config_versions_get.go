package configversions

import (
	"net/http"
	"strconv"

	"github.com/gin-gonic/gin"
	coreStructs "github.com/m247europe/go-core-libs/structs"
	cdnStructs "github.com/m247europe/go-core-libs/structs/cdn"
)

func (a *Api) ConfigVersionsGet(c *gin.Context) {
	var response coreStructs.BaseMultiSelectResponse[[]cdnStructs.ConfigVersionResponse]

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

	versions, count, err := a.Database().GetConfigVersionsPage(limitInt, pageInt)
	if err != nil {
		a.LogMessage(c, http.StatusInternalServerError, err, "Failed to get config versions")
		a.ReturnJson(c, http.StatusInternalServerError, "Failed to get config versions, Please contact support")
		return
	}

	response.Count = count
	response.Limit = limitInt
	response.Results = []cdnStructs.ConfigVersionResponse{}
	for _, v := range versions {
		r, err := versionResponse(v)
		if err != nil {
			a.LogMessage(c, http.StatusInternalServerError, err, "Failed to decode config version")
			a.ReturnJson(c, http.StatusInternalServerError, "Failed to get config versions, Please contact support")
			return
		}
		response.Results = append(response.Results, r)
	}
	a.ReturnJson(c, http.StatusOK, response)
}
