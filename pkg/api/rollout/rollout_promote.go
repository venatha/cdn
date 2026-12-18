package rollout

import "github.com/gin-gonic/gin"

func (a *Api) RolloutPromote(c *gin.Context) {
	a.rolloutAction(c, "rollout.promote", func() error {
		return a.Database().PromoteLatest()
	})
}
