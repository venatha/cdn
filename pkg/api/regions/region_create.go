package regions

import (
	"cdn/pkg/database"
	"errors"
	"net/http"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/m247europe/go-core-libs/audit/auditv1"
	cdnStructs "github.com/m247europe/go-core-libs/structs/cdn"
)

func (a *Api) RegionCreate(c *gin.Context) {
	e := a.AuditEntry(c)
	e.Action = "region.create"

	var request cdnStructs.RegionRequest
	err := c.ShouldBindJSON(&request)
	if err != nil {
		a.LogMessage(c, http.StatusBadRequest, err, "Failed to decode JSON body")
		a.ReturnJson(c, http.StatusBadRequest, "Failed to decode JSON body")
		return
	}

	if err := validateRegion(request); err != nil {
		a.LogMessage(c, http.StatusBadRequest, err, "Invalid region")
		a.ReturnJson(c, http.StatusBadRequest, err.Error())
		return
	}

	_, err = a.Database().GetRegionByCode(request.Code)
	if err == nil {
		a.LogMessage(c, http.StatusConflict, nil, "Region code already exists")
		a.ReturnJson(c, http.StatusConflict, "Region code already exists")
		return
	}
	if !errors.Is(err, database.ErrNotFound) {
		a.LogMessage(c, http.StatusInternalServerError, err, "Failed to get region")
		a.ReturnJson(c, http.StatusInternalServerError, "Failed to create region, Please contact support")
		return
	}

	region := regionFor(uuid.New().String(), request)
	e.Target = &auditv1.Target{Type: "region", Id: region.Id, Name: region.Name}
	if err := a.Database().CreateRegion(&region); err != nil {
		a.LogMessage(c, http.StatusInternalServerError, err, "Failed to create region")
		a.ReturnJson(c, http.StatusInternalServerError, "Failed to create region, Please contact support")
		return
	}
	e.After = regionResponse(region)
	a.ReturnJsonCreated(c, "/regions", region.Id)
}
