package anycastprefixes

import (
	"cdn/pkg/database"
	"errors"
	"net/http"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/m247europe/go-core-libs/audit/auditv1"
)

func (a *Api) AnycastPrefixDelete(c *gin.Context) {
	e := a.AuditEntry(c)
	e.Action = "anycast_prefix.delete"

	id := c.Param("id")
	if _, err := uuid.Parse(id); err != nil {
		a.LogMessage(c, http.StatusBadRequest, nil, "Invalid anycast prefix ID")
		a.ReturnJson(c, http.StatusBadRequest, "Invalid anycast prefix ID")
		return
	}
	e.Target = &auditv1.Target{Type: "anycast_prefix", Id: id}

	existing, err := a.Database().GetAnycastPrefix(id)
	if errors.Is(err, database.ErrNotFound) {
		a.LogMessage(c, http.StatusNotFound, nil, "Anycast prefix not found")
		a.ReturnJson(c, http.StatusNotFound, "Anycast prefix not found")
		return
	}
	if err != nil {
		a.LogMessage(c, http.StatusInternalServerError, err, "Failed to get anycast prefix")
		a.ReturnJson(c, http.StatusInternalServerError, "Failed to delete anycast prefix, Please contact support")
		return
	}
	e.Target.Name = existing.Prefix
	e.Before = prefixResponse(*existing)

	if err := a.Database().DeleteAnycastPrefix(id); err != nil {
		a.LogMessage(c, http.StatusInternalServerError, err, "Failed to delete anycast prefix")
		a.ReturnJson(c, http.StatusInternalServerError, "Failed to delete anycast prefix, Please contact support")
		return
	}
	a.ReturnJson(c, http.StatusOK, "Anycast prefix deleted")
}
