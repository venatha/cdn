package zones

import (
	"cdn/pkg/config"
	"cdn/pkg/database"
	"cdn/pkg/verifier"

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
	ResolveAccountName(c *gin.Context) (string, bool)
	ResolveRequestId(c *gin.Context) string
	ReturnJson(c *gin.Context, code int, body any)
	ReturnJsonCreated(c *gin.Context, location string, id string)
	LogMessage(c *gin.Context, code int, err error, message string)
	IsStaff(c *gin.Context) bool
	AuditEntry(c *gin.Context) *audit.Entry
	Database() *database.Database
	Verifier() *verifier.Verifier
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
	base := a.PrivateRouter().Group("/zones")
	account := a.PrivateRouter().Group("/accounts/:accountName/zones")

	base.GET("", mw.Authorize("view_services"), a.ZonesGet)
	account.GET("", mw.Authorize("view_services"), a.ZonesGet)

	base.POST("", mw.Authorize("manage_services"), a.ZoneCreate)
	account.POST("", mw.Authorize("manage_services"), a.ZoneCreate)

	base.GET("/:id", mw.Authorize("view_services"), a.ZoneGet)
	account.GET("/:id", mw.Authorize("view_services"), a.ZoneGet)

	base.DELETE("/:id", mw.Authorize("manage_services"), a.ZoneDelete)
	account.DELETE("/:id", mw.Authorize("manage_services"), a.ZoneDelete)

	base.POST("/:id/verify", mw.Authorize("manage_services"), a.ZoneVerify)
	account.POST("/:id/verify", mw.Authorize("manage_services"), a.ZoneVerify)
}
