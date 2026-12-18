package rollout

import (
	"net/http"
	"time"

	"github.com/gin-gonic/gin"
	cdnStructs "github.com/m247europe/go-core-libs/structs/cdn"
)

func (a *Api) RolloutGet(c *gin.Context) {
	response, err := a.rolloutResponse()
	if err != nil {
		a.LogMessage(c, http.StatusInternalServerError, err, "Failed to get rollout")
		a.ReturnJson(c, http.StatusInternalServerError, "Failed to get rollout, Please contact support")
		return
	}

	nodes, err := a.Database().GetCanaryNodes(time.Now().Add(-nodeActive))
	if err != nil {
		a.LogMessage(c, http.StatusInternalServerError, err, "Failed to get canary nodes")
		a.ReturnJson(c, http.StatusInternalServerError, "Failed to get rollout, Please contact support")
		return
	}
	response.CanaryNodes = []cdnStructs.NodeResponse{}
	for _, n := range nodes {
		response.CanaryNodes = append(response.CanaryNodes, cdnStructs.NodeResponse{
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
