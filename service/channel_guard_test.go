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
	"github.com/dengyie/apihub/relaykit/types"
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

func TestPostTextConsumeQuotaUsesCanonicalBillingUsageAndEstimatedFlag(t *testing.T) {
	db := setupChannelGuardTest(t)
	oldLogDB := model.LOG_DB
	oldLogConsume := common.LogConsumeEnabled
	oldBatch := common.BatchUpdateEnabled
	model.LOG_DB = db
	common.LogConsumeEnabled = true
	common.BatchUpdateEnabled = false
	t.Cleanup(func() {
		model.LOG_DB = oldLogDB
		common.LogConsumeEnabled = oldLogConsume
		common.BatchUpdateEnabled = oldBatch
	})
	require.NoError(t, db.AutoMigrate(&model.User{}, &model.Token{}, &model.Log{}, &model.SubscriptionOrder{}, &model.UserSubscription{}))

	user := model.User{
		Username: "guard-test-user",
		Quota:    100_000_000,
		Status:   common.UserStatusEnabled,
		Group:    "default",
	}
	require.NoError(t, db.Create(&user).Error)
	tok := model.Token{
		UserId:      user.Id,
		Key:         "sk-guard-test",
		Name:        "guard-test",
		RemainQuota: 100_000_000,
		Status:      common.TokenStatusEnabled,
	}
	require.NoError(t, db.Create(&tok).Error)

	chSetting := kitdto.ChannelSettings{
		BudgetCurrency:              "CNY",
		BudgetCapTotal:              30,
		BudgetStopThreshold:         28,
		BudgetInputPricePerMillion:  2,
		BudgetOutputPricePerMillion: 8,
	}
	ch := model.Channel{
		Id:     711,
		Type:   constant.ChannelTypeOpenAI,
		Key:    "k",
		Status: common.ChannelStatusEnabled,
		Name:   "canonical-usage-channel",
		Models: "gpt-5.1",
		Group:  "default",
	}
	ch.SetSetting(chSetting)
	require.NoError(t, db.Create(&ch).Error)

	// 1. Canonical BillingUsage with zero top-level prompt/completion tokens:
	//    1,000,000 input (800,000 cached, ignored conservatively) * 2 + 500,000 output * 8 = 6.00 CNY (6,000,000 micros).
	ctx1, _ := gin.CreateTestContext(httptest.NewRecorder())
	ctx1.Set("request_id", "req-guard-canonical-1")
	relayInfo1 := &relaycommon.RelayInfo{
		RelayFormat:     types.RelayFormatOpenAIResponses,
		OriginModelName: "gpt-5.1",
		UsingGroup:      "default",
		UserId:          user.Id,
		TokenId:         tok.Id,
		StartTime:       time.Now(),
		ChannelMeta: &relaycommon.ChannelMeta{
			ChannelId:      ch.Id,
			ChannelName:    ch.Name,
			ChannelSetting: chSetting,
		},
	}
	responsesUsage := &kitdto.Usage{
		InputTokens:  1_000_000,
		OutputTokens: 500_000,
		TotalTokens:  1_500_000,
		InputTokensDetails: &kitdto.InputTokenDetails{
			CachedTokens: 800_000,
		},
	}
	originUsage := &kitdto.Usage{
		BillingUsage: kitdto.NewOpenAIResponsesBillingUsage(responsesUsage),
	}
	PostTextConsumeQuota(ctx1, relayInfo1, originUsage, nil)

	ledger1, err := model.GetChannelBudgetLedger(ch.Id)
	require.NoError(t, err)
	assert.Equal(t, int64(1_000_000), ledger1.TotalPromptTokens)
	assert.Equal(t, int64(500_000), ledger1.TotalCompletionTokens)
	assert.Equal(t, int64(6_000_000), ledger1.AccumulatedCostMicros)
	assert.Equal(t, int64(0), ledger1.EstimatedFallbackCount)

	// 2. BillingUsage.Estimated == true triggers the 1.25x conservative fallback ceiling
	ctx2, _ := gin.CreateTestContext(httptest.NewRecorder())
	ctx2.Set("request_id", "req-guard-estimated-2")
	relayInfo2 := &relaycommon.RelayInfo{
		RelayFormat:     types.RelayFormatOpenAIResponses,
		OriginModelName: "gpt-5.1",
		UsingGroup:      "default",
		UserId:          user.Id,
		TokenId:         tok.Id,
		StartTime:       time.Now(),
		ChannelMeta: &relaycommon.ChannelMeta{
			ChannelId:      ch.Id,
			ChannelName:    ch.Name,
			ChannelSetting: chSetting,
		},
	}
	estBilling := kitdto.NewOpenAIResponsesBillingUsage(&kitdto.Usage{InputTokens: 800_000, OutputTokens: 400_000})
	estBilling.Estimated = true
	estUsage := &kitdto.Usage{
		PromptTokens:     800_000,
		CompletionTokens: 400_000,
		TotalTokens:      1_200_000,
		BillingUsage:     estBilling,
	}
	PostTextConsumeQuota(ctx2, relayInfo2, estUsage, nil)

	ledger2, err := model.GetChannelBudgetLedger(ch.Id)
	require.NoError(t, err)
	// + (1,000,000 * 2 + 500,000 * 8) = +6,000,000 micros -> 12,000,000 micros
	assert.Equal(t, int64(2_000_000), ledger2.TotalPromptTokens)
	assert.Equal(t, int64(1_000_000), ledger2.TotalCompletionTokens)
	assert.Equal(t, int64(12_000_000), ledger2.AccumulatedCostMicros)
	assert.Equal(t, int64(1), ledger2.EstimatedFallbackCount)

	// 3. ResponsesUsageAccumulator.Finish sets EstimatedLocally when estimating missing upstream usage
	accInfo := &relaycommon.RelayInfo{ChannelMeta: &relaycommon.ChannelMeta{UpstreamModelName: "gpt-4o"}}
	accInfo.SetEstimatePromptTokens(250)
	acc := NewResponsesUsageAccumulator(accInfo)
	acc.Observe(&kitdto.ResponsesStreamResponse{Type: "response.output_text.delta", Delta: "hello world"})
	accUsage := acc.Finish()
	assert.True(t, acc.EstimatedLocally())
	assert.Equal(t, 250, accUsage.PromptTokens)
	assert.Greater(t, accUsage.CompletionTokens, 0)
}

func TestChannelGuardSweepDoesNotDisableOnLedgerReadError(t *testing.T) {
	db := setupChannelGuardTest(t)

	ch := model.Channel{
		Id:     712,
		Type:   constant.ChannelTypeOpenAI,
		Key:    "k",
		Status: common.ChannelStatusEnabled,
		Name:   "sweep-transient-db-err",
		Models: "deepseek-v4-flash",
		Group:  "default",
	}
	ch.SetSetting(kitdto.ChannelSettings{
		BudgetCurrency:              "CNY",
		BudgetCapTotal:              30,
		BudgetStopThreshold:         28,
		BudgetInputPricePerMillion:  2,
		BudgetOutputPricePerMillion: 8,
	})
	require.NoError(t, db.Create(&ch).Error)

	require.NoError(t, db.Exec("ALTER TABLE channel_budget_ledgers RENAME TO channel_budget_ledgers_bak").Error)
	t.Cleanup(func() {
		_ = db.Exec("ALTER TABLE channel_budget_ledgers_bak RENAME TO channel_budget_ledgers").Error
	})

	blocked, _, kind := model.CheckChannelGuard(&ch)
	assert.True(t, blocked)
	assert.Equal(t, model.ChannelGuardTripLedgerError, kind)

	RunChannelGuardSweepOnce()

	var row model.Channel
	require.NoError(t, db.First(&row, ch.Id).Error)
	assert.Equal(t, common.ChannelStatusEnabled, row.Status, "transient ledger read error must not permanently disable channel during sweep")
}
