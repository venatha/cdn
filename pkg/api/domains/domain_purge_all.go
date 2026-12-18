package domains

import (
	"cdn/pkg/database"
	"net/http"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
)

func (a *Api) DomainPurgeAll(c *gin.Context) {
	e := a.AuditEntry(c)
	e.Action = "domain.purge_all"

	domain, ok := a.getDomain(c, "Failed to purge, Please contact support")
	if !ok {
		return
	}
	e.Before = cacheResponse(domain.Domain)

	createdBy, _ := a.ResolveUsername(c)
	purge := database.Purge{
		Id:          uuid.New().String(),
		DomainId:    domain.Id,
		AccountName: domain.AccountName,
		Urls:        []string{},
		IsAll:       true,
		Status:      database.PurgePending,
		CreatedBy:   createdBy,
	}
	generation, err := a.Database().PurgeAll(&purge)
	if err != nil {
		a.LogMessage(c, http.StatusInternalServerError, err, "Failed to purge all")
		a.ReturnJson(c, http.StatusInternalServerError, "Failed to purge, Please contact support")
		return
	}
	domain.Generation = generation
	e.After = cacheResponse(domain.Domain)
	a.ReturnJson(c, http.StatusAccepted, purgeResponse(purge))
}
