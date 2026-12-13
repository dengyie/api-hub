package model

import (
	"sync/atomic"
	"testing"
	"time"

	"github.com/dengyie/apihub/common"
	"github.com/dengyie/apihub/relaykit/dto"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func setupChannelBudgetLedgerTest(t *testing.T) {
	t.Helper()
	setupChannelQuotaCapTest(t)
	require.NoError(t, DB.Exec("DELETE FROM channel_budget_ledgers").Error)
	RegisterChannelGuardTripHandler(nil)
	t.Cleanup(func() {
		RegisterChannelGuardTripHandler(nil)
	})
}

func TestChannelConservativeBudgetAccountingAndRestartPersistence(t *testing.T) {
	setupChannelBudgetLedgerTest(t)

	now := time.Date(2026, 12, 14, 10, 0, 0, 0, time.FixedZone("CST", 8*3600))
	restoreNow := SetChannelQuotaNowFunc(func() time.Time { return now })
	defer restoreNow()

	priorityHigh := int64(10)
	priorityFallback := int64(9)
	huaweiSetting := dto.ChannelSettings{
		ExpiresAt:                   "2027-01-12T23:59:59+08:00",
		BudgetCurrency:              "CNY",
		BudgetCapTotal:              30,
		BudgetStopThreshold:         28,
		BudgetInputPricePerMillion:  2,
		BudgetOutputPricePerMillion: 8,
	}

	huawei := Channel{
		Name:     "huawei-maas-deepseek",
		Type:     58,
		Key:      "hw-secret-test",
		Status:   common.ChannelStatusEnabled,
		Models:   "deepseek-v4-flash",
		Group:    "default",
		Priority: &priorityHigh,
	}
	huawei.SetSetting(huaweiSetting)
	require.NoError(t, huawei.Insert())

	fallback := Channel{
		Name:     "fallback-deepseek",
		Type:     1,
		Key:      "fb-secret-test",
		Status:   common.ChannelStatusEnabled,
		Models:   "deepseek-v4-flash",
		Group:    "default",
		Priority: &priorityFallback,
	}
	require.NoError(t, fallback.Insert())

	// 1. First small call: 1,000,000 prompt (2 CNY) + 1,000,000 completion (8 CNY) = 10 CNY (10,000,000 micros)
	res1, err := RecordChannelConservativeBudgetUsage(huawei.Id, huawei.Name, huaweiSetting, 1_000_000, 1_000_000, false)
	require.NoError(t, err)
	assert.Equal(t, int64(10_000_000), res1.DeltaCostMicros)
	assert.Equal(t, int64(10_000_000), res1.Ledger.AccumulatedCostMicros)
	assert.Equal(t, int64(1), res1.Ledger.TotalRequests)
	assert.Equal(t, int64(0), res1.Ledger.EstimatedFallbackCount)
	assert.False(t, res1.Tripped)
	assert.False(t, IsChannelQuotaExhausted(&huawei))

	// 2. Simulate process restart: wipe all in-memory state and re-seed from SQLite ledger
	ResetAllChannelQuotaCapStates()

	ledgerAfterRestart, err := GetChannelBudgetLedger(huawei.Id)
	require.NoError(t, err)
	assert.Equal(t, int64(10_000_000), ledgerAfterRestart.AccumulatedCostMicros)
	assert.Equal(t, int64(1_000_000), ledgerAfterRestart.TotalPromptTokens)
	assert.Equal(t, int64(1_000_000), ledgerAfterRestart.TotalCompletionTokens)
	assert.Equal(t, int64(1), ledgerAfterRestart.TotalRequests)
	assert.False(t, IsChannelQuotaExhausted(&huawei))

	// 3. Second call with fallback flag: 1,000,000 prompt (2 CNY) + 2,000,000 completion (16 CNY) = 18 CNY -> total 28 CNY >= 28 threshold!
	res2, err := RecordChannelConservativeBudgetUsage(huawei.Id, huawei.Name, huaweiSetting, 1_000_000, 2_000_000, true)
	require.NoError(t, err)
	assert.Equal(t, int64(18_000_000), res2.DeltaCostMicros)
	assert.Equal(t, int64(28_000_000), res2.Ledger.AccumulatedCostMicros)
	assert.Equal(t, int64(2), res2.Ledger.TotalRequests)
	assert.Equal(t, int64(1), res2.Ledger.EstimatedFallbackCount)
	assert.True(t, res2.Tripped)
	assert.True(t, res2.JustTripped)
	assert.Contains(t, res2.Reason, "30 元预算已用尽")
	assert.Contains(t, res2.Reason, "已自动停用")

	// 4. Wipe memory again to confirm tripped state stays tripped across restarts
	ResetAllChannelQuotaCapStates()

	var tripNotifies atomic.Int32
	RegisterChannelGuardTripHandler(func(channelID int, channelName string, kind ChannelGuardTripKind, reason string) {
		if channelID == huawei.Id && kind == ChannelGuardTripBudget {
			tripNotifies.Add(1)
		}
	})

	for _, memCache := range []bool{false, true} {
		common.MemoryCacheEnabled = memCache
		if memCache {
			InitChannelCache()
		}
		blocked, reason, kind := CheckChannelGuard(&huawei)
		assert.True(t, blocked)
		assert.Equal(t, ChannelGuardTripBudget, kind)
		assert.Contains(t, reason, "30 元预算已用尽")

		candidates, err := GetChannelCandidates("default", "deepseek-v4-flash", nil)
		require.NoError(t, err)
		picked := candidates.Pick(0, nil, "")
		require.NotNil(t, picked)
		assert.Equal(t, fallback.Id, picked.Id, "memCache=%v must route to fallback channel", memCache)
	}
	assert.Equal(t, int32(1), tripNotifies.Load(), "trip handler should deduplicate repeated checks")
}

func TestChannelExpiryGuardGMT8BoundaryAndFailClosed(t *testing.T) {
	setupChannelBudgetLedgerTest(t)

	beijing := time.FixedZone("CST", 8*3600)
	current := time.Date(2027, 1, 12, 23, 59, 59, 0, beijing)
	restoreNow := SetChannelQuotaNowFunc(func() time.Time { return current.UTC() })
	defer restoreNow()

	priorityHigh := int64(10)
	priorityFallback := int64(9)
	huawei := Channel{
		Name:     "huawei-maas-deepseek",
		Type:     58,
		Key:      "hw-key",
		Status:   common.ChannelStatusEnabled,
		Models:   "deepseek-v4-flash",
		Group:    "default",
		Priority: &priorityHigh,
	}
	huawei.SetSetting(dto.ChannelSettings{
		ExpiresAt:                   "2027-01-12T23:59:59+08:00",
		BudgetCurrency:              "CNY",
		BudgetCapTotal:              30,
		BudgetStopThreshold:         28,
		BudgetInputPricePerMillion:  2,
		BudgetOutputPricePerMillion: 8,
	})
	require.NoError(t, huawei.Insert())

	fallback := Channel{
		Name:     "fallback-deepseek",
		Type:     1,
		Key:      "fb-key",
		Status:   common.ChannelStatusEnabled,
		Models:   "deepseek-v4-flash",
		Group:    "default",
		Priority: &priorityFallback,
	}
	require.NoError(t, fallback.Insert())

	// At exact deadline 2027-01-12 23:59:59+08:00 -> still active
	blocked, _, kind := CheckChannelGuard(&huawei)
	assert.False(t, blocked)
	assert.Equal(t, ChannelGuardTripNone, kind)

	// 1 second past deadline -> blocked immediately and trip handler fires once
	current = time.Date(2027, 1, 13, 0, 0, 0, 0, beijing)
	var expiryNotifies atomic.Int32
	RegisterChannelGuardTripHandler(func(channelID int, channelName string, kind ChannelGuardTripKind, reason string) {
		if channelID == huawei.Id && kind == ChannelGuardTripExpiry {
			expiryNotifies.Add(1)
		}
	})

	for _, memCache := range []bool{false, true} {
		common.MemoryCacheEnabled = memCache
		if memCache {
			InitChannelCache()
		}
		blocked, reason, kind := CheckChannelGuard(&huawei)
		assert.True(t, blocked)
		assert.Equal(t, ChannelGuardTripExpiry, kind)
		assert.Contains(t, reason, "已超过有效期")

		candidates, err := GetChannelCandidates("default", "deepseek-v4-flash", nil)
		require.NoError(t, err)
		picked := candidates.Pick(0, nil, "")
		require.NotNil(t, picked)
		assert.Equal(t, fallback.Id, picked.Id)
	}
	assert.Equal(t, int32(1), expiryNotifies.Load())

	// Malformed expires_at fails closed
	badCh := Channel{
		Id:     999001,
		Name:   "malformed-expiry",
		Status: common.ChannelStatusEnabled,
	}
	badCh.SetSetting(dto.ChannelSettings{ExpiresAt: "not-a-timestamp"})
	blocked, reason, kind := CheckChannelGuard(&badCh)
	assert.True(t, blocked)
	assert.Equal(t, ChannelGuardTripExpiry, kind)
	assert.Contains(t, reason, "有效期配置无效")
}
