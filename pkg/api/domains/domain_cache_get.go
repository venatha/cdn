package domains

import (
	"net/http"

	"github.com/gin-gonic/gin"
)

func (a *Api) DomainCacheGet(c *gin.Context) {
	domain, ok := a.getDomain(c, "Failed to get cache settings, Please contact support")
	if !ok {
		return
	}
	a.ReturnJson(c, http.StatusOK, cacheResponse(domain.Domain))
}
