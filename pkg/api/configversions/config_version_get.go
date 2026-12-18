package configversions

import (
	"cdn/pkg/database"
	"errors"
	"net/http"
	"strconv"

	"github.com/gin-gonic/gin"
)

func (a *Api) ConfigVersionGet(c *gin.Context) {
	version, err := strconv.ParseUint(c.Param("version"), 10, 64)
	if err != nil {
		a.LogMessage(c, http.StatusBadRequest, err, "Invalid version")
		a.ReturnJson(c, http.StatusBadRequest, "Invalid version")
		return
	}

	v, err := a.Database().GetConfigVersion(version)
	if errors.Is(err, database.ErrNotFound) {
		a.LogMessage(c, http.StatusNotFound, nil, "Config version not found")
		a.ReturnJson(c, http.StatusNotFound, "Config version not found")
		return
	}
	if err != nil {
		a.LogMessage(c, http.StatusInternalServerError, err, "Failed to get config version")
		a.ReturnJson(c, http.StatusInternalServerError, "Failed to get config version, Please contact support")
		return
	}

	response, err := versionResponse(*v)
	if err != nil {
		a.LogMessage(c, http.StatusInternalServerError, err, "Failed to decode config version")
		a.ReturnJson(c, http.StatusInternalServerError, "Failed to get config version, Please contact support")
		return
	}
	a.ReturnJson(c, http.StatusOK, response)
}
