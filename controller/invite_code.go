package controller

import (
	"errors"
	"net/http"
	"strconv"

	"github.com/dengyie/apihub/common"
	"github.com/dengyie/apihub/model"

	"github.com/gin-gonic/gin"
)

// GetInviteCodes lists all one-time invite codes (admin only).
func GetInviteCodes(c *gin.Context) {
	codes, err := model.GetAllInviteCodes()
	if err != nil {
		common.ApiError(c, err)
		return
	}
	c.JSON(http.StatusOK, gin.H{"success": true, "message": "", "data": codes})
}

// CreateInviteCodes generates count single-use long codes (admin only).
func CreateInviteCodes(c *gin.Context) {
	var req struct {
		Count int    `json:"count"`
		Note  string `json:"note"`
	}
	if err := common.DecodeJson(c.Request.Body, &req); err != nil {
		common.ApiError(c, err)
		return
	}
	if req.Count <= 0 || req.Count > 1000 {
		common.ApiError(c, errors.New("count must be between 1 and 1000"))
		return
	}
	codes, err := model.CreateInviteCodes(req.Count, req.Note)
	if err != nil {
		common.ApiError(c, err)
		return
	}
	common.SysLog("admin generated " + strconv.Itoa(len(codes)) + " one-time invite codes")
	c.JSON(http.StatusOK, gin.H{"success": true, "message": "", "data": codes})
}

// DisableInviteCode revokes an unused code (admin only).
func DisableInviteCode(c *gin.Context) {
	id, err := strconv.Atoi(c.Param("id"))
	if err != nil {
		common.ApiError(c, err)
		return
	}
	if err := model.DisableInviteCode(id); err != nil {
		common.ApiError(c, err)
		return
	}
	c.JSON(http.StatusOK, gin.H{"success": true, "message": ""})
}
