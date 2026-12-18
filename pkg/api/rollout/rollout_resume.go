package rollout

import "github.com/gin-gonic/gin"

func (a *Api) RolloutResume(c *gin.Context) {
	a.rolloutAction(c, "rollout.resume", func() error {
		return a.Database().SetRolloutFlags(false, false)
	})
}
