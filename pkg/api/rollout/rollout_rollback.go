package rollout

import "github.com/gin-gonic/gin"

func (a *Api) RolloutRollback(c *gin.Context) {
	a.rolloutAction(c, "rollout.rollback", func() error {
		return a.Database().SetRolloutFlags(true, true)
	})
}
