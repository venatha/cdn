package rollout

import "github.com/gin-gonic/gin"

func (a *Api) RolloutHalt(c *gin.Context) {
	a.rolloutAction(c, "rollout.halt", func() error {
		state, err := a.Database().GetRolloutState()
		if err != nil {
			return err
		}
		return a.Database().SetRolloutFlags(true, state.IsRolledBack)
	})
}
