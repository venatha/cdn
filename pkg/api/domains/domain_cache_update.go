package domains

import (
	"net/http"

	"github.com/gin-gonic/gin"
	cdnStructs "github.com/m247europe/go-core-libs/structs/cdn"
)

func (a *Api) DomainCacheUpdate(c *gin.Context) {
	e := a.AuditEntry(c)
	e.Action = "domain.cache.update"

	domain, ok := a.getDomain(c, "Failed to update cache settings, Please contact support")
	if !ok {
		return
	}

	var request cdnStructs.DomainCache
	err := c.ShouldBindJSON(&request)
	if err != nil {
		a.LogMessage(c, http.StatusBadRequest, err, "Failed to decode JSON body")
		a.ReturnJson(c, http.StatusBadRequest, "Failed to decode JSON body")
		return
	}

	cache, err := validateCache(request)
	if err != nil {
		a.LogMessage(c, http.StatusBadRequest, err, "Invalid cache settings")
		a.ReturnJson(c, http.StatusBadRequest, err.Error())
		return
	}
	if cache.MaxBytes != domain.CacheMaxBytes && !a.IsStaff(c) {
		a.LogMessage(c, http.StatusForbidden, nil, "Customer tried to change max_bytes")
		a.ReturnJson(c, http.StatusForbidden, "max_bytes can only be changed by staff")
		return
	}
	e.Before = cacheResponse(domain.Domain)

	domain.CacheEnabled = cache.Enabled
	domain.CacheExtensions = cache.Extensions
	domain.CacheDefaultTtl = cache.DefaultTtl
	domain.CacheMaxBytes = cache.MaxBytes
	domain.CacheStaleIfError = cache.StaleIfError
	domain.CacheStaleWhileRevalidate = cache.StaleWhileRevalidate
	if err := a.Database().UpdateDomain(&domain.Domain); err != nil {
		a.LogMessage(c, http.StatusInternalServerError, err, "Failed to update cache settings")
		a.ReturnJson(c, http.StatusInternalServerError, "Failed to update cache settings, Please contact support")
		return
	}
	e.After = cacheResponse(domain.Domain)
	a.ReturnJson(c, http.StatusOK, e.After)
}
