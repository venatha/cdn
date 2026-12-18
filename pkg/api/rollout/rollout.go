package rollout

import (
	"net/http"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/m247europe/go-core-libs/audit/auditv1"
	cdnStructs "github.com/m247europe/go-core-libs/structs/cdn"
)

const nodeActive = 10 * time.Minute

func (a *Api) rolloutResponse() (*cdnStructs.RolloutResponse, error) {
	state, err := a.Database().GetRolloutState()
	if err != nil {
		return nil, err
	}
	latest, err := a.Database().LatestConfigVersion()
	if err != nil {
		return nil, err
	}
	return &cdnStructs.RolloutResponse{
		LatestVersion:   latest,
		PromotedVersion: state.PromotedVersion,
		IsHalted:        state.IsHalted,
		IsRolledBack:    state.IsRolledBack,
		Reason:          state.Reason,
		UpdatedAt:       state.UpdatedAt,
	}, nil
}

// rolloutAction records a staff action on the rollout, with the state before and after it.
func (a *Api) rolloutAction(c *gin.Context, action string, apply func() error) {
	e := a.AuditEntry(c)
	e.Action = action
	e.Target = &auditv1.Target{Type: "rollout", Id: "config", Name: "Config rollout"}

	before, err := a.rolloutResponse()
	if err != nil {
		a.LogMessage(c, http.StatusInternalServerError, err, "Failed to get rollout")
		a.ReturnJson(c, http.StatusInternalServerError, "Failed to update rollout, Please contact support")
		return
	}
	e.Before = before

	if err := apply(); err != nil {
		a.LogMessage(c, http.StatusInternalServerError, err, "Failed to update rollout")
		a.ReturnJson(c, http.StatusInternalServerError, "Failed to update rollout, Please contact support")
		return
	}

	after, err := a.rolloutResponse()
	if err != nil {
		a.LogMessage(c, http.StatusInternalServerError, err, "Failed to get rollout")
		a.ReturnJson(c, http.StatusInternalServerError, "Failed to update rollout, Please contact support")
		return
	}
	e.After = after
	a.ReturnJson(c, http.StatusOK, after)
}
