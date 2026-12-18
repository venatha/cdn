package domains

import (
	"net/http"

	"github.com/gin-gonic/gin"
)

func (a *Api) DomainRegionsGet(c *gin.Context) {
	domain, ok := a.getDomain(c, "Failed to get domain regions, Please contact support")
	if !ok {
		return
	}

	regions, err := a.Database().GetDomainRegions([]string{domain.Id})
	if err != nil {
		a.LogMessage(c, http.StatusInternalServerError, err, "Failed to get domain regions")
		a.ReturnJson(c, http.StatusInternalServerError, "Failed to get domain regions, Please contact support")
		return
	}
	a.ReturnJson(c, http.StatusOK, regionResponses(regions[domain.Id]))
}
