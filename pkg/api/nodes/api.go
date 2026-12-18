package nodes

import (
	"cdn/pkg/config"
	"cdn/pkg/database"

	"github.com/gin-gonic/gin"
)

type Middleware struct {
	Authorize func(permission string) gin.HandlerFunc
	StaffOnly func() gin.HandlerFunc
}

type Ai interface {
	GetConfig() *config.Config
	PrivateRouter() *gin.RouterGroup
	ReturnJson(c *gin.Context, code int, body any)
	LogMessage(c *gin.Context, code int, err error, message string)
	Database() *database.Database
}

type Api struct {
	Ai
}

func New(a Ai) *Api {
	return &Api{
		Ai: a,
	}
}

func (a *Api) Register(mw Middleware) {
	base := a.PrivateRouter().Group("/nodes")
	regions := a.PrivateRouter().Group("/regions")

	base.GET("", mw.StaffOnly(), a.NodesGet)
	regions.GET("/:id/nodes", mw.StaffOnly(), a.NodesGet)
}
