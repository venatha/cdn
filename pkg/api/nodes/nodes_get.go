package nodes

import (
	"net/http"
	"strconv"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	coreStructs "github.com/m247europe/go-core-libs/structs"
	cdnStructs "github.com/m247europe/go-core-libs/structs/cdn"
)

func (a *Api) NodesGet(c *gin.Context) {
	var response coreStructs.BaseMultiSelectResponse[[]cdnStructs.NodeResponse]

	regionId := c.Param("id")
	if regionId != "" {
		if _, err := uuid.Parse(regionId); err != nil {
			a.LogMessage(c, http.StatusBadRequest, nil, "Invalid region ID")
			a.ReturnJson(c, http.StatusBadRequest, "Invalid region ID")
			return
		}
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

	nodes, count, err := a.Database().GetNodes(regionId, limitInt, pageInt)
	if err != nil {
		a.LogMessage(c, http.StatusInternalServerError, err, "Failed to get nodes")
		a.ReturnJson(c, http.StatusInternalServerError, "Failed to get nodes, Please contact support")
		return
	}

	response.Count = count
	response.Limit = limitInt
	response.Results = []cdnStructs.NodeResponse{}
	for _, n := range nodes {
		response.Results = append(response.Results, cdnStructs.NodeResponse{
			RegionId:       n.RegionId,
			Name:           n.Name,
			AppliedVersion: n.AppliedVersion,
			AppliedPurge:   n.AppliedPurge,
			IsReady:        n.IsReady,
			Error:          n.Error,
			FirstSeenAt:    n.FirstSeenAt,
			LastSeenAt:     n.LastSeenAt,
		})
	}
	a.ReturnJson(c, http.StatusOK, response)
}
