package anycastprefixes

import (
	"cdn/pkg/database"
	"net/http"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/m247europe/go-core-libs/audit/auditv1"
	cdnStructs "github.com/m247europe/go-core-libs/structs/cdn"
)

func (a *Api) AnycastPrefixCreate(c *gin.Context) {
	e := a.AuditEntry(c)
	e.Action = "anycast_prefix.create"

	var request cdnStructs.AnycastPrefixRequest
	err := c.ShouldBindJSON(&request)
	if err != nil {
		a.LogMessage(c, http.StatusBadRequest, err, "Failed to decode JSON body")
		a.ReturnJson(c, http.StatusBadRequest, "Failed to decode JSON body")
		return
	}

	prefix, err := normalisePrefix(request.Prefix)
	if err != nil {
		a.LogMessage(c, http.StatusBadRequest, err, "Invalid anycast prefix")
		a.ReturnJson(c, http.StatusBadRequest, err.Error())
		return
	}

	exists, err := a.Database().AnycastPrefixExists(prefix)
	if err != nil {
		a.LogMessage(c, http.StatusInternalServerError, err, "Failed to check anycast prefix")
		a.ReturnJson(c, http.StatusInternalServerError, "Failed to create anycast prefix, Please contact support")
		return
	}
	if exists {
		a.LogMessage(c, http.StatusConflict, nil, "Anycast prefix already exists")
		a.ReturnJson(c, http.StatusConflict, "Anycast prefix already exists")
		return
	}

	p := database.AnycastPrefix{Id: uuid.New().String(), Prefix: prefix}
	e.Target = &auditv1.Target{Type: "anycast_prefix", Id: p.Id, Name: p.Prefix}
	if err := a.Database().CreateAnycastPrefix(&p); err != nil {
		a.LogMessage(c, http.StatusInternalServerError, err, "Failed to create anycast prefix")
		a.ReturnJson(c, http.StatusInternalServerError, "Failed to create anycast prefix, Please contact support")
		return
	}
	e.After = prefixResponse(p)
	a.ReturnJsonCreated(c, "/anycast-prefixes", p.Id)
}
