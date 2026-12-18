package regions

import (
	"cdn/pkg/database"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"net/http"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/m247europe/go-core-libs/audit/auditv1"
	cdnStructs "github.com/m247europe/go-core-libs/structs/cdn"
)

func (a *Api) RegionTokenRotate(c *gin.Context) {
	e := a.AuditEntry(c)
	e.Action = "region.token.rotate"

	regionId := c.Param("id")
	if _, err := uuid.Parse(regionId); err != nil {
		a.LogMessage(c, http.StatusBadRequest, nil, "Invalid region ID")
		a.ReturnJson(c, http.StatusBadRequest, "Invalid region ID")
		return
	}
	e.Target = &auditv1.Target{Type: "region", Id: regionId}

	region, err := a.Database().GetRegion(regionId)
	if errors.Is(err, database.ErrNotFound) {
		a.LogMessage(c, http.StatusNotFound, nil, "Region not found")
		a.ReturnJson(c, http.StatusNotFound, "Region not found")
		return
	}
	if err != nil {
		a.LogMessage(c, http.StatusInternalServerError, err, "Failed to get region")
		a.ReturnJson(c, http.StatusInternalServerError, "Failed to rotate token, Please contact support")
		return
	}
	e.Target.Name = region.Name
	e.Before = regionResponse(*region)

	token := rand.Text() + rand.Text()
	hash := sha256.Sum256([]byte(token))
	if err := a.Database().SetRegionTokenHash(regionId, hex.EncodeToString(hash[:])); err != nil {
		a.LogMessage(c, http.StatusInternalServerError, err, "Failed to save region token")
		a.ReturnJson(c, http.StatusInternalServerError, "Failed to rotate token, Please contact support")
		return
	}
	region.TokenHash = hex.EncodeToString(hash[:])
	e.After = regionResponse(*region)
	a.ReturnJson(c, http.StatusOK, cdnStructs.RegionTokenResponse{Token: token})
}
