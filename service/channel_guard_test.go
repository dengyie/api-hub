package service

import (
	"net/http/httptest"
	"testing"
	"time"

	"github.com/dengyie/apihub/common"
	"github.com/dengyie/apihub/constant"
	"github.com/dengyie/apihub/dto"
	"github.com/dengyie/apihub/model"
	relaycommon "github.com/dengyie/apihub/relay/common"
	kitdto "github.com/dengyie/apihub/relaykit/dto"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

func setupChannelGuardTest(t *testing.T) *gorm.DB {
	t.Helper()
	db := setupChannelSelectTest(t)
	sqlDB, err := db.DB()
	require.NoError(t, err)
	sqlDB.SetMaxOpenConns(1)
	require.NoError(t, db.AutoMigrate(&model.ChannelBudgetLedger{}))

	common.MemoryCacheEnabled = false
	model.ResetAllChannelQuotaCapStates()
	t.Cleanup(func() {
		model.ResetAllChannelQuotaCapStates()
		model.RegisterChannelGuardTripHandler(nil)
	})
	return db
}

func TestRecordChannelBudgetIgnoresCacheDiscountAndTripsAt28CNY(t *testing.T) {
	db := setupChannelGuardTest(t)

	beijing := time.FixedZone("CST", 8*3600)
	now := time.Date(2026, 12, 14, 12, 0, 0, 0, beijing)
	restoreNow := model.SetChannelQuotaNowFunc(func() time.Time { return now.UTC() })
	defer restoreNow()

	const modelName = "deepseek-v4-flash"
	huaweiSetting := kitdto.ChannelSettings{
		ExpiresAt:                   "2027-01-12T23:59:59+08:00",
		BudgetCurrency:              "CNY",
		BudgetCapTotal:              30,
		BudgetStopThreshold:         28,
		BudgetInputPricePerMillion:  2,
		BudgetOutputPricePerMillion: 8,
	}

	prio10 := int64(10)
	prio9 := int64(9)
	hw := model.Channel{
		Id:       601,
		Type:     constant.ChannelTypeAdvancedCustom,
		Key:      "hw-key",
		Status:   common.ChannelStatusEnabled,
		Name:     "huawei-maas-deepseek",
		Models:   modelName,
		Group:    "default",
		Priority: &prio10,
	}
	hw.SetSetting(huaweiSetting)
	require.NoError(t, db.Create(&hw).Error)
	require.NoError(t, db.Create(&model.Ability{
		Group: "default", Model: modelName, ChannelId: hw.Id, Enabled: true, Priority: &prio10,
	}).Error)

	fb := model.Channel{
		Id:       602,
		Type:     constant.ChannelTypeOpenAI,
		Key:      "fb-key",
		Status:   common.ChannelStatusEnabled,
		Name:     "fallback-deepseek-p9",
		Models:   modelName,
		Group:    "default",
		Priority: &prio9,
	}
	require.NoError(t, db.Create(&fb).Error)
	require.NoError(t, db.Create(&model.Ability{
		Group: "default", Model: modelName, ChannelId: fb.Id, Enabled: true, Priority: &prio9,
	}).Error)

	// Before consumption: priority 10 selects Huawei channel
	c0, r0 := newSelectRetryParam(modelName, nil)
	picked0, _, selErr0 := SelectChannelForRequest(c0, modelName, r0)
	require.Nil(t, selErr0)
	require.NotNil(t, picked0)
	assert.Equal(t, hw.Id, picked0.Id)

	// 1. Upstream reports 1,000,000 prompt tokens with 900,000 cached_tokens + 1,000,000 completion tokens.
	// Conservative pricing ignores cache discount: 1M * 2 + 1M * 8 = 10.00 CNY (10,000,000 micros).
	ctx1, _ := gin.CreateTestContext(httptest.NewRecorder())
	relayInfo := &relaycommon.RelayInfo{
		ChannelMeta: &relaycommon.ChannelMeta{
			ChannelId:      hw.Id,
			ChannelName:    hw.Name,
			ChannelSetting: huaweiSetting,
		},
	}
	originUsage := &kitdto.Usage{
		PromptTokens:     1_000_000,
		CompletionTokens: 1_000_000,
		PromptTokensDetails: kitdto.InputTokenDetails{
			CachedTokens: 900_000,
		},
	}
	RecordChannelBudgetAfterConsume(ctx1, relayInfo, originUsage, textQuotaSummary{PromptTokens: 100_000, CompletionTokens: 1_000_000})

	ledger1, err := model.GetChannelBudgetLedger(hw.Id)
	require.NoError(t, err)
	assert.Equal(t, int64(10_000_000), ledger1.AccumulatedCostMicros)
	assert.Equal(t, int64(0), ledger1.EstimatedFallbackCount)

	// Channel still enabled after 10 CNY
	var hwRow model.Channel
	require.NoError(t, db.First(&hwRow, hw.Id).Error)
	assert.Equal(t, common.ChannelStatusEnabled, hwRow.Status)

	// 2. Missing usage fallback: 800,000 estimated prompt * 1.25 = 1,000,000 (2 CNY)
	//    + 1,600,000 completion * 1.25 = 2,000,000 (16 CNY) -> +18.00 CNY = 28.00 CNY -> TRIPS!
	ctx2, _ := gin.CreateTestContext(httptest.NewRecorder())
	common.SetContextKey(ctx2, constant.ContextKeyLocalCountTokens, true)
	relayInfo.SetEstimatePromptTokens(800_000)
	RecordChannelBudgetAfterConsume(ctx2, relayInfo, nil, textQuotaSummary{
		PromptTokens:     800_000,
		CompletionTokens: 1_600_000,
	})

	ledger2, err := model.GetChannelBudgetLedger(hw.Id)
	require.NoError(t, err)
	assert.Equal(t, int64(28_000_000), ledger2.AccumulatedCostMicros)
	assert.Equal(t, int64(1), ledger2.EstimatedFallbackCount)
	assert.Contains(t, ledger2.TrippedReason, "30 元预算已用尽")

	// Channel and ability are immediately disabled in DB
	require.NoError(t, db.First(&hwRow, hw.Id).Error)
	assert.Equal(t, common.ChannelStatusManuallyDisabled, hwRow.Status)
	var ab model.Ability
	require.NoError(t, db.Where("channel_id = ? AND model = ?", hw.Id, modelName).First(&ab).Error)
	assert.False(t, ab.Enabled)

	// Unpinned routing falls back to P9 channel
	c1, r1 := newSelectRetryParam(modelName, nil)
	picked1, _, selErr1 := SelectChannelForRequest(c1, modelName, r1)
	require.Nil(t, selErr1)
	require.NotNil(t, picked1)
	assert.Equal(t, fb.Id, picked1.Id)

	// Pinned routing returns explicit 403 budget exhaustion message
	cPin, rPin := newSelectRetryParam(modelName, nil)
	GetChannelConstraints(cPin).AddPin(dto.ChannelPin{
		ChannelId: hw.Id,
		Source:    dto.PinSourceToken,
		Rank:      dto.PinRankToken,
		RetryMode: dto.PinRetrySingleAttempt,
	})
	pinnedSelected, _, pinErr := SelectChannelForRequest(cPin, modelName, rPin)
	assert.Nil(t, pinnedSelected)
	require.NotNil(t, pinErr)
	assert.Equal(t, 403, pinErr.StatusCode)
	assert.Contains(t, pinErr.Message, "30 元预算已用尽")
}

func TestChannelGuardSweepDisablesExpiredChannelAndFallsBack(t *testing.T) {
	db := setupChannelGuardTest(t)

	beijing := time.FixedZone("CST", 8*3600)
	now := time.Date(2027, 1, 13, 0, 0, 5, 0, beijing)
	restoreNow := model.SetChannelQuotaNowFunc(func() time.Time { return now.UTC() })
	defer restoreNow()

	const modelName = "deepseek-v4-flash"
	prio10 := int64(10)
	prio9 := int64(9)
	hw := model.Channel{
		Id:       701,
		Type:     constant.ChannelTypeAdvancedCustom,
		Key:      "hw-key",
		Status:   common.ChannelStatusEnabled,
		Name:     "huawei-maas-deepseek",
		Models:   modelName,
		Group:    "default",
		Priority: &prio10,
	}
	hw.SetSetting(kitdto.ChannelSettings{
		ExpiresAt:                   "2027-01-12T23:59:59+08:00",
		BudgetCurrency:              "CNY",
		BudgetCapTotal:              30,
		BudgetStopThreshold:         28,
		BudgetInputPricePerMillion:  2,
		BudgetOutputPricePerMillion: 8,
	})
	require.NoError(t, db.Create(&hw).Error)
	require.NoError(t, db.Create(&model.Ability{
		Group: "default", Model: modelName, ChannelId: hw.Id, Enabled: true, Priority: &prio10,
	}).Error)

	fb := model.Channel{
		Id:       702,
		Type:     constant.ChannelTypeOpenAI,
		Key:      "fb-key",
		Status:   common.ChannelStatusEnabled,
		Name:     "fallback-deepseek-p9",
		Models:   modelName,
		Group:    "default",
		Priority: &prio9,
	}
	require.NoError(t, db.Create(&fb).Error)
	require.NoError(t, db.Create(&model.Ability{
		Group: "default", Model: modelName, ChannelId: fb.Id, Enabled: true, Priority: &prio9,
	}).Error)

	RunChannelGuardSweepOnce()

	var hwRow model.Channel
	require.NoError(t, db.First(&hwRow, hw.Id).Error)
	assert.Equal(t, common.ChannelStatusManuallyDisabled, hwRow.Status)
	assert.Contains(t, hwRow.GetOtherInfo()["status_reason"], "已超过有效期")

	var ab model.Ability
	require.NoError(t, db.Where("channel_id = ? AND model = ?", hw.Id, modelName).First(&ab).Error)
	assert.False(t, ab.Enabled)

	c, r := newSelectRetryParam(modelName, nil)
	picked, _, selErr := SelectChannelForRequest(c, modelName, r)
	require.Nil(t, selErr)
	require.NotNil(t, picked)
	assert.Equal(t, fb.Id, picked.Id)
}
