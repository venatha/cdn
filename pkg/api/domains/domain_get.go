package domains

import (
	"net/http"

	"github.com/gin-gonic/gin"
)

func (a *Api) DomainGet(c *gin.Context) {
	domain, ok := a.getDomain(c, "Failed to get domain, Please contact support")
	if !ok {
		return
	}

	response, err := a.domainResponse(*domain)
	if err != nil {
		a.LogMessage(c, http.StatusInternalServerError, err, "Failed to get domain details")
		a.ReturnJson(c, http.StatusInternalServerError, "Failed to get domain, Please contact support")
		return
	}
	a.ReturnJson(c, http.StatusOK, response)
}
