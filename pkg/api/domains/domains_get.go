package domains

import (
	"net/http"
	"strconv"

	"github.com/gin-gonic/gin"
	coreStructs "github.com/m247europe/go-core-libs/structs"
	cdnStructs "github.com/m247europe/go-core-libs/structs/cdn"
)

func (a *Api) DomainsGet(c *gin.Context) {
	var response coreStructs.BaseMultiSelectResponse[[]cdnStructs.DomainResponse]

	accountName, ok := a.ResolveAccountName(c)
	if !ok {
		a.LogMessage(c, http.StatusInternalServerError, nil, "Failed to resolve account name")
		a.ReturnJson(c, http.StatusInternalServerError, "Failed to get account")
		return
	}

	page := c.DefaultQuery("page", "1")
	pageInt, err := strconv.Atoi(page)
	if err != nil || pageInt < 1 {
		a.LogMessage(c, http.StatusBadRequest, err, "Invalid page number")
		a.ReturnJson(c, http.StatusBadRequest, "Invalid page number")
		return
	}

	limit := c.DefaultQuery("limit", "25")
	limitInt, err := strconv.Atoi(limit)
	if err != nil || limitInt < 1 {
		a.LogMessage(c, http.StatusBadRequest, err, "Invalid limit")
		a.ReturnJson(c, http.StatusBadRequest, "Invalid limit")
		return
	}

	domains, count, err := a.Database().GetDomains(accountName, limitInt, pageInt)
	if err != nil {
		a.LogMessage(c, http.StatusInternalServerError, err, "Failed to get domains")
		a.ReturnJson(c, http.StatusInternalServerError, "Failed to get domains, Please contact support")
		return
	}
	results, err := a.domainResponses(domains)
	if err != nil {
		a.LogMessage(c, http.StatusInternalServerError, err, "Failed to get domain details")
		a.ReturnJson(c, http.StatusInternalServerError, "Failed to get domains, Please contact support")
		return
	}

	response.Count = count
	response.Limit = limitInt
	response.Results = results
	a.ReturnJson(c, http.StatusOK, response)
}
