package domains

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
	ResolveAccountName(c *gin.Context) (string, bool)
	ResolveUsername(c *gin.Context) (string, bool)
	ResolveRequestId(c *gin.Context) string
	ReturnJson(c *gin.Context, code int, body any)
	ReturnJsonCreated(c *gin.Context, location string, id string)
	LogMessage(c *gin.Context, code int, err error, message string)
	IsStaff(c *gin.Context) bool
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
	base := a.PrivateRouter().Group("/domains")
	account := a.PrivateRouter().Group("/accounts/:accountName/domains")

	base.GET("", mw.Authorize("view_services"), a.DomainsGet)
	account.GET("", mw.Authorize("view_services"), a.DomainsGet)

	base.POST("", mw.Authorize("manage_services"), a.DomainCreate)
	account.POST("", mw.Authorize("manage_services"), a.DomainCreate)

	base.GET("/:id", mw.Authorize("view_services"), a.DomainGet)
	account.GET("/:id", mw.Authorize("view_services"), a.DomainGet)

	base.PUT("/:id", mw.Authorize("manage_services"), a.DomainUpdate)
	account.PUT("/:id", mw.Authorize("manage_services"), a.DomainUpdate)

	base.DELETE("/:id", mw.Authorize("manage_services"), a.DomainDelete)
	account.DELETE("/:id", mw.Authorize("manage_services"), a.DomainDelete)

	base.GET("/:id/cache", mw.Authorize("view_services"), a.DomainCacheGet)
	account.GET("/:id/cache", mw.Authorize("view_services"), a.DomainCacheGet)

	base.PUT("/:id/cache", mw.Authorize("manage_services"), a.DomainCacheUpdate)
	account.PUT("/:id/cache", mw.Authorize("manage_services"), a.DomainCacheUpdate)

	base.GET("/:id/regions", mw.Authorize("view_services"), a.DomainRegionsGet)
	account.GET("/:id/regions", mw.Authorize("view_services"), a.DomainRegionsGet)

	base.PUT("/:id/regions/:regionId", mw.Authorize("manage_services"), a.DomainRegionAdd)
	account.PUT("/:id/regions/:regionId", mw.Authorize("manage_services"), a.DomainRegionAdd)

	base.DELETE("/:id/regions/:regionId", mw.Authorize("manage_services"), a.DomainRegionRemove)
	account.DELETE("/:id/regions/:regionId", mw.Authorize("manage_services"), a.DomainRegionRemove)

	base.GET("/:id/certificate", mw.Authorize("view_services"), a.DomainCertificateGet)
	account.GET("/:id/certificate", mw.Authorize("view_services"), a.DomainCertificateGet)

	base.PUT("/:id/certificate", mw.Authorize("manage_services"), a.DomainCertificateUpdate)
	account.PUT("/:id/certificate", mw.Authorize("manage_services"), a.DomainCertificateUpdate)

	base.DELETE("/:id/certificate", mw.Authorize("manage_services"), a.DomainCertificateDelete)
	account.DELETE("/:id/certificate", mw.Authorize("manage_services"), a.DomainCertificateDelete)

	base.POST("/:id/purge", mw.Authorize("manage_services"), a.DomainPurge)
	account.POST("/:id/purge", mw.Authorize("manage_services"), a.DomainPurge)

	base.POST("/:id/purge-all", mw.Authorize("manage_services"), a.DomainPurgeAll)
	account.POST("/:id/purge-all", mw.Authorize("manage_services"), a.DomainPurgeAll)

	base.GET("/:id/purges", mw.Authorize("view_services"), a.DomainPurgesGet)
	account.GET("/:id/purges", mw.Authorize("view_services"), a.DomainPurgesGet)
}
