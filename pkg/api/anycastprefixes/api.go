package anycastprefixes

import (
	"cdn/pkg/config"
	"cdn/pkg/database"

	"github.com/gin-gonic/gin"
	"github.com/m247europe/go-core-libs/audit"
)

type Middleware struct {
	Authorize func(permission string) gin.HandlerFunc
	StaffOnly func() gin.HandlerFunc
}

type Ai interface {
	GetConfig() *config.Config
	PrivateRouter() *gin.RouterGroup
	ResolveRequestId(c *gin.Context) string
	ReturnJson(c *gin.Context, code int, body any)
	ReturnJsonCreated(c *gin.Context, location string, id string)
	LogMessage(c *gin.Context, code int, err error, message string)
	AuditEntry(c *gin.Context) *audit.Entry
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
	base := a.PrivateRouter().Group("/anycast-prefixes")

	base.GET("", mw.StaffOnly(), a.AnycastPrefixesGet)
	base.POST("", mw.StaffOnly(), a.AnycastPrefixCreate)
	base.DELETE("/:id", mw.StaffOnly(), a.AnycastPrefixDelete)
}
