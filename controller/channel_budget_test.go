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
	"github.com/dengyie/apihub/service"
	"github.com/dengyie/apihub/service/authz"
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
	prevLogDB := model.LOG_DB
	prevMemCache := common.MemoryCacheEnabled
	prevRedis := common.RedisEnabled
	prevMaster := common.IsMasterNode
	dsn := fmt.Sprintf("file:%s?mode=memory&cache=shared", strings.ReplaceAll(t.Name(), "/", "_"))
	db, err := gorm.Open(sqlite.Open(dsn), &gorm.Config{})
	require.NoError(t, err)
	sqlDB, err := db.DB()
	require.NoError(t, err)
	sqlDB.SetMaxOpenConns(1)
	require.NoError(t, db.AutoMigrate(
		&model.Channel{},
		&model.Ability{},
		&model.ChannelBudgetLedger{},
		&model.User{},
		&model.Token{},
		&model.Log{},
		&model.AuditLog{},
		&model.CasbinRule{},
		&model.AuthzRole{},
	))

	model.DB = db
	model.LOG_DB = db
	common.MemoryCacheEnabled = false
	common.RedisEnabled = false
	common.IsMasterNode = true
	require.NoError(t, authz.Init(db))
	model.ResetAllChannelQuotaCapStates()
	t.Cleanup(func() {
		model.ResetAllChannelQuotaCapStates()
		model.RegisterChannelGuardTripHandler(nil)
		model.DB = prevDB
		model.LOG_DB = prevLogDB
		common.MemoryCacheEnabled = prevMemCache
		common.RedisEnabled = prevRedis
		common.IsMasterNode = prevMaster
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

func TestUpdateChannelMergesHiddenBudgetKeysBeforeValidation(t *testing.T) {
	db := setupControllerChannelBudgetTestDB(t)

	initialSetting := dto.ChannelSettings{
		Proxy:                       "http://127.0.0.1:8080",
		ExpiresAt:                   "2027-01-12T23:59:59+08:00",
		BudgetCurrency:              "CNY",
		BudgetCapTotal:              30,
		BudgetStopThreshold:         28,
		BudgetInputPricePerMillion:  2,
		BudgetOutputPricePerMillion: 8,
	}
	ch := model.Channel{
		Type:   constant.ChannelTypeOpenAI,
		Name:   "huawei-update-guard",
		Key:    "sk-test",
		Status: common.ChannelStatusEnabled,
		Models: "deepseek-v4-flash",
		Group:  "default",
	}
	ch.SetSetting(initialSetting)
	require.NoError(t, ch.Insert())

	sendUpdate := func(settingJSON string) (bool, string) {
		gin.SetMode(gin.TestMode)
		rec := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(rec)
		c.Set("id", 1)
		c.Set("role", common.RoleRootUser)
		bodyBytes, err := common.Marshal(map[string]any{
			"id":      ch.Id,
			"type":    ch.Type,
			"name":    ch.Name,
			"models":  ch.Models,
			"group":   ch.Group,
			"setting": settingJSON,
		})
		require.NoError(t, err)
		c.Request = httptest.NewRequest(http.MethodPut, "/api/channel/", strings.NewReader(string(bodyBytes)))
		c.Request.Header.Set("Content-Type", "application/json")
		UpdateChannel(c)

		var resp struct {
			Success bool   `json:"success"`
			Message string `json:"message"`
		}
		require.NoError(t, common.Unmarshal(rec.Body.Bytes(), &resp))
		return resp.Success, resp.Message
	}

	// 1. Partial valid update: change proxy & lower threshold while omitting prices/cap/expiry
	ok, msg := sendUpdate(`{"proxy":"http://127.0.0.1:8081","budget_stop_threshold":25}`)
	require.True(t, ok, "partial valid update should succeed after merging hidden keys, got: %s", msg)

	var stored model.Channel
	require.NoError(t, db.First(&stored, ch.Id).Error)
	storedSetting := stored.GetSetting()
	assert.Equal(t, "http://127.0.0.1:8081", storedSetting.Proxy)
	assert.Equal(t, 25.0, storedSetting.BudgetStopThreshold)
	assert.Equal(t, 30.0, storedSetting.BudgetCapTotal)
	assert.Equal(t, 2.0, storedSetting.BudgetInputPricePerMillion)
	assert.Equal(t, 8.0, storedSetting.BudgetOutputPricePerMillion)
	assert.Equal(t, "2027-01-12T23:59:59+08:00", storedSetting.ExpiresAt)

	// 2. Price zeroing bypass: omitting budget_stop_threshold while zeroing prices must be rejected
	ok, msg = sendUpdate(`{"proxy":"http://127.0.0.1:8081","budget_input_price_per_million":0,"budget_output_price_per_million":0}`)
	assert.False(t, ok)
	assert.Contains(t, msg, "budget_input_price_per_million or budget_output_price_per_million must be > 0")

	require.NoError(t, db.First(&stored, ch.Id).Error)
	assert.Equal(t, 2.0, stored.GetSetting().BudgetInputPricePerMillion)
	assert.Equal(t, 8.0, stored.GetSetting().BudgetOutputPricePerMillion)

	// 3. Cap inversion bypass: omitting budget_stop_threshold (25) while setting cap=20 must be rejected
	ok, msg = sendUpdate(`{"budget_cap_total":20}`)
	assert.False(t, ok)
	assert.Contains(t, msg, "cannot exceed budget_cap_total")

	require.NoError(t, db.First(&stored, ch.Id).Error)
	assert.Equal(t, 30.0, stored.GetSetting().BudgetCapTotal)
}

func TestGetChannelBudgetStatusClearsStaleTripWhenThresholdRaised(t *testing.T) {
	db := setupControllerChannelBudgetTestDB(t)

	setting1 := dto.ChannelSettings{
		ExpiresAt:                   "2027-01-12T23:59:59+08:00",
		BudgetCurrency:              "CNY",
		BudgetCapTotal:              30,
		BudgetStopThreshold:         28,
		BudgetInputPricePerMillion:  2,
		BudgetOutputPricePerMillion: 8,
	}
	ch := model.Channel{
		Id:     802,
		Type:   constant.ChannelTypeOpenAI,
		Name:   "huawei-raised-threshold",
		Key:    "sk-test",
		Status: common.ChannelStatusManuallyDisabled,
		Models: "deepseek-v4-flash",
		Group:  "default",
	}
	ch.SetSetting(setting1)
	require.NoError(t, db.Create(&ch).Error)

	_, err := model.RecordChannelConservativeBudgetUsage(ch.Id, ch.Name, setting1, 2_000_000, 3_000_000, false) // 28 CNY (trips)
	require.NoError(t, err)

	fetchBudget := func() channelBudgetStatusResponse {
		gin.SetMode(gin.TestMode)
		rec := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(rec)
		c.Params = gin.Params{{Key: "id", Value: fmt.Sprint(ch.Id)}}
		c.Request = httptest.NewRequest(http.MethodGet, fmt.Sprintf("/api/channel/%d/budget", ch.Id), nil)
		GetChannelBudgetStatus(c)
		require.Equal(t, http.StatusOK, rec.Code)
		var resp struct {
			Success bool                        `json:"success"`
			Data    channelBudgetStatusResponse `json:"data"`
		}
		require.NoError(t, common.Unmarshal(rec.Body.Bytes(), &resp))
		require.True(t, resp.Success)
		return resp.Data
	}

	beforeRaise := fetchBudget()
	assert.True(t, beforeRaise.Tripped)
	assert.NotZero(t, beforeRaise.TrippedAt)
	assert.Contains(t, beforeRaise.TrippedReason, "30 元预算已用尽")

	// Raise cap/threshold in DB before any new request arrives
	setting2 := setting1
	setting2.BudgetCapTotal = 60
	setting2.BudgetStopThreshold = 58
	ch.SetSetting(setting2)
	ch.Status = common.ChannelStatusEnabled
	require.NoError(t, ch.Update())

	afterRaise := fetchBudget()
	assert.False(t, afterRaise.Tripped)
	assert.Zero(t, afterRaise.TrippedAt)
	assert.Empty(t, afterRaise.TrippedReason)
	assert.InDelta(t, 30.0, afterRaise.RemainingUntilStop, 1e-6)
	assert.InDelta(t, 32.0, afterRaise.RemainingTotalBudget, 1e-6)
}

func TestChannelTestRecordsConservativeBudgetLedgerAndTrips(t *testing.T) {
	db := setupControllerChannelBudgetTestDB(t)
	service.InitChannelGuard()

	testUser := model.User{
		Username: "channel-test-budget-user",
		Status:   common.UserStatusEnabled,
		Role:     common.RoleRootUser,
		Group:    "default",
		Quota:    100_000_000,
	}
	testUser.SetSetting(dto.UserSetting{AcceptUnsetRatioModel: true})
	require.NoError(t, db.Create(&testUser).Error)

	var upstreamCalls int
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		upstreamCalls++
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{
			"id":"chatcmpl-test",
			"object":"chat.completion",
			"model":"deepseek-v4-flash",
			"choices":[{"index":0,"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}],
			"usage":{"prompt_tokens":500000,"completion_tokens":1000000,"total_tokens":1500000}
		}`))
	}))
	defer server.Close()

	baseURL := server.URL
	chSetting := dto.ChannelSettings{
		ExpiresAt:                   "2027-01-12T23:59:59+08:00",
		BudgetCurrency:              "CNY",
		BudgetCapTotal:              10,
		BudgetStopThreshold:         8,
		BudgetInputPricePerMillion:  2,
		BudgetOutputPricePerMillion: 8,
	}
	ch := model.Channel{
		Id:      803,
		Type:    constant.ChannelTypeOpenAI,
		Name:    "test-channel-budget-trip",
		Key:     "sk-test",
		Status:  common.ChannelStatusEnabled,
		Models:  "deepseek-v4-flash",
		Group:   "default",
		BaseURL: &baseURL,
	}
	ch.SetSetting(chSetting)
	require.NoError(t, db.Create(&ch).Error)
	require.NoError(t, db.Create(&model.Ability{Group: "default", Model: "deepseek-v4-flash", ChannelId: ch.Id, Enabled: true}).Error)

	// 500k*2 + 1M*8 = 9.00 CNY >= 8.00 threshold -> succeeds once, records ledger, and trips channel!
	res1 := testChannel(context.Background(), &ch, testUser.Id, "deepseek-v4-flash", string(constant.EndpointTypeOpenAI), false)
	require.NoError(t, res1.localErr)
	require.Nil(t, res1.newAPIError)
	assert.Equal(t, 1, upstreamCalls)

	ledger, err := model.GetChannelBudgetLedger(ch.Id)
	require.NoError(t, err)
	assert.Equal(t, int64(500_000), ledger.TotalPromptTokens)
	assert.Equal(t, int64(1_000_000), ledger.TotalCompletionTokens)
	assert.Equal(t, int64(1), ledger.TotalRequests)
	assert.Equal(t, int64(9_000_000), ledger.AccumulatedCostMicros)
	assert.NotZero(t, ledger.TrippedAt)

	var updated model.Channel
	require.NoError(t, db.First(&updated, ch.Id).Error)
	assert.Equal(t, common.ChannelStatusManuallyDisabled, updated.Status)

	// Subsequent testChannel is blocked before touching upstream server
	res2 := testChannel(context.Background(), &updated, testUser.Id, "deepseek-v4-flash", string(constant.EndpointTypeOpenAI), false)
	require.Error(t, res2.localErr)
	assert.Contains(t, res2.localErr.Error(), "预算已用尽")
	assert.Equal(t, 1, upstreamCalls)
}
