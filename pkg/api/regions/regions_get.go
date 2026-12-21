package regions

import (
	"net/http"
	"strconv"

	"github.com/gin-gonic/gin"
	coreStructs "github.com/m247europe/go-core-libs/structs"
	cdnStructs "github.com/m247europe/go-core-libs/structs/cdn"
)

func (a *Api) RegionsGet(c *gin.Context) {
	var response coreStructs.BaseMultiSelectResponse[[]cdnStructs.RegionResponse]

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

	isStaff := a.IsStaff(c)
	regions, count, err := a.Database().GetRegions(isStaff, limitInt, pageInt)
	if err != nil {
		a.LogMessage(c, http.StatusInternalServerError, err, "Failed to get regions")
		a.ReturnJson(c, http.StatusInternalServerError, "Failed to get regions, Please contact support")
		return
	}

	response.Count = count
	response.Limit = limitInt
	response.Results = []cdnStructs.RegionResponse{}
	for _, region := range regions {
		r := regionResponse(region)
		if !isStaff {
			r.UnicastV4 = ""
			r.UnicastV6 = ""
			r.HasToken = false
			r.IsCanary = false
			r.BgpCommunities = nil
		}
		response.Results = append(response.Results, r)
	}
	a.ReturnJson(c, http.StatusOK, response)
}
