package controller

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/dengyie/apihub/common"
	"github.com/dengyie/apihub/constant"
	"github.com/dengyie/apihub/model"
	"github.com/dengyie/apihub/relaykit/dto"
	"github.com/dengyie/apihub/setting/operation_setting"
	"github.com/gin-gonic/gin"
	"github.com/glebarez/sqlite"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

func setupControllerChannelBudgetTestDB(t *testing.T) *gorm.DB {
	t.Helper()
	prevDB := model.DB
	prevMemCache := common.MemoryCacheEnabled
	dsn := fmt.Sprintf("file:%s?mode=memory&cache=shared", strings.ReplaceAll(t.Name(), "/", "_"))
	db, err := gorm.Open(sqlite.Open(dsn), &gorm.Config{})
	require.NoError(t, err)
	sqlDB, err := db.DB()
	require.NoError(t, err)
	sqlDB.SetMaxOpenConns(1)
	require.NoError(t, db.AutoMigrate(&model.Channel{}, &model.Ability{}, &model.ChannelBudgetLedger{}))

	model.DB = db
	common.MemoryCacheEnabled = false
	model.ResetAllChannelQuotaCapStates()
	t.Cleanup(func() {
		model.ResetAllChannelQuotaCapStates()
		model.DB = prevDB
		common.MemoryCacheEnabled = prevMemCache
		_ = sqlDB.Close()
	})
	return db
}

func TestGetChannelBudgetStatusAndChannelTestGuards(t *testing.T) {
	db := setupControllerChannelBudgetTestDB(t)

	beijing := time.FixedZone("CST", 8*3600)
	now := time.Date(2026, 12, 14, 14, 0, 0, 0, beijing)
	restoreNow := model.SetChannelQuotaNowFunc(func() time.Time { return now.UTC() })
	defer restoreNow()

	chSetting := dto.ChannelSettings{
		ExpiresAt:                   "2027-01-12T23:59:59+08:00",
		BudgetCurrency:              "CNY",
		BudgetCapTotal:              30,
		BudgetStopThreshold:         28,
		BudgetInputPricePerMillion:  2,
		BudgetOutputPricePerMillion: 8,
	}
	ch := model.Channel{
		Id:     801,
		Type:   constant.ChannelTypeAdvancedCustom,
		Name:   "huawei-maas-deepseek",
		Key:    "hw-key",
		Status: common.ChannelStatusEnabled,
		Models: "deepseek-v4-flash",
		Group:  "default",
	}
	ch.SetSetting(chSetting)
	require.NoError(t, db.Create(&ch).Error)

	_, err := model.RecordChannelConservativeBudgetUsage(ch.Id, ch.Name, chSetting, 500_000, 1_000_000, false)
	require.NoError(t, err) // 1.0 + 8.0 = 9.0 CNY

	// 1. Endpoint returns accurate ledger and remaining budget
	gin.SetMode(gin.TestMode)
	rec := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(rec)
	c.Params = gin.Params{{Key: "id", Value: "801"}}
	c.Request = httptest.NewRequest(http.MethodGet, "/api/channel/801/budget", nil)
	GetChannelBudgetStatus(c)

	require.Equal(t, http.StatusOK, rec.Code)
	var resp struct {
		Success bool                        `json:"success"`
		Data    channelBudgetStatusResponse `json:"data"`
	}
	require.NoError(t, common.Unmarshal(rec.Body.Bytes(), &resp))
	require.True(t, resp.Success)
	assert.Equal(t, 801, resp.Data.ChannelID)
	assert.Equal(t, "CNY", resp.Data.Currency)
	assert.InDelta(t, 9.0, resp.Data.AccumulatedCost, 1e-6)
	assert.InDelta(t, 19.0, resp.Data.RemainingUntilStop, 1e-6)
	assert.InDelta(t, 21.0, resp.Data.RemainingTotalBudget, 1e-6)
	assert.False(t, resp.Data.Tripped)
	assert.False(t, resp.Data.Expired)

	// 2. When expired, testChannel refuses to send any upstream request and auto-test excludes it
	now = time.Date(2027, 1, 13, 0, 0, 1, 0, beijing)
	res := testChannel(context.Background(), &ch, 1, "deepseek-v4-flash", "", false)
	require.Error(t, res.localErr)
	assert.Contains(t, res.localErr.Error(), "已超过有效期")

	selected := selectChannelsForAutomaticTest([]*model.Channel{&ch}, operation_setting.ChannelTestModeScheduledAll)
	assert.Empty(t, selected, "expired channel must be excluded from automatic channel tests")
}
