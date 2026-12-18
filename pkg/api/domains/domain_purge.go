package domains

import (
	"cdn/pkg/database"
	"errors"
	"net/http"
	"net/url"
	"slices"
	"strings"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	cdnStructs "github.com/m247europe/go-core-libs/structs/cdn"
)

const maxPurgeUrls = 100

func (a *Api) DomainPurge(c *gin.Context) {
	e := a.AuditEntry(c)
	e.Action = "domain.purge"

	domain, ok := a.getDomain(c, "Failed to purge, Please contact support")
	if !ok {
		return
	}

	var request cdnStructs.PurgeRequest
	err := c.ShouldBindJSON(&request)
	if err != nil {
		a.LogMessage(c, http.StatusBadRequest, err, "Failed to decode JSON body")
		a.ReturnJson(c, http.StatusBadRequest, "Failed to decode JSON body")
		return
	}
	if len(request.Urls) == 0 || len(request.Urls) > maxPurgeUrls {
		a.LogMessage(c, http.StatusBadRequest, nil, "Invalid purge URL count")
		a.ReturnJson(c, http.StatusBadRequest, "urls must contain between 1 and 100 URLs")
		return
	}

	var urls []string
	for _, raw := range request.Urls {
		u, err := purgeUrl(domain.Hostname, raw)
		if err != nil {
			a.LogMessage(c, http.StatusBadRequest, err, "Invalid purge URL")
			a.ReturnJson(c, http.StatusBadRequest, err.Error())
			return
		}
		if !slices.Contains(urls, u) {
			urls = append(urls, u)
		}
	}

	createdBy, _ := a.ResolveUsername(c)
	purge := database.Purge{
		Id:          uuid.New().String(),
		DomainId:    domain.Id,
		AccountName: domain.AccountName,
		Urls:        urls,
		IsSoft:      request.Soft,
		Status:      database.PurgePending,
		CreatedBy:   createdBy,
	}
	if err := a.Database().CreatePurge(&purge); err != nil {
		a.LogMessage(c, http.StatusInternalServerError, err, "Failed to create purge")
		a.ReturnJson(c, http.StatusInternalServerError, "Failed to purge, Please contact support")
		return
	}
	e.After = purgeResponse(purge)
	a.ReturnJson(c, http.StatusAccepted, e.After)
}

func purgeUrl(hostname string, raw string) (string, error) {
	u, err := url.Parse(strings.TrimSpace(raw))
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.User != nil {
		return "", errors.New("purge URLs must be full http:// or https:// URLs")
	}
	host := strings.ToLower(u.Hostname())
	matches := host == hostname
	if name, ok := strings.CutPrefix(hostname, "*."); ok {
		label, found := strings.CutSuffix(host, "."+name)
		matches = found && label != "" && !strings.Contains(label, ".")
	}
	if !matches {
		return "", errors.New(raw + " is not on " + hostname)
	}
	if !strings.HasPrefix(u.EscapedPath(), "/") {
		u.Path = "/"
	}
	return u.Scheme + "://" + host + u.RequestURI(), nil
}

func purgeResponse(p database.Purge) cdnStructs.PurgeResponse {
	urls := []string(p.Urls)
	if urls == nil {
		urls = []string{}
	}
	return cdnStructs.PurgeResponse{
		Id:        p.Id,
		Urls:      urls,
		Soft:      p.IsSoft,
		IsAll:     p.IsAll,
		Status:    p.Status,
		CreatedBy: p.CreatedBy,
		CreatedAt: p.CreatedAt,
		DoneAt:    p.DoneAt,
	}
}
