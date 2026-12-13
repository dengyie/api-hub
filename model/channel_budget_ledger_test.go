package model

import (
	"sync"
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

func TestChannelBudgetDBSeedErrorFailsClosedAndPreservesLedger(t *testing.T) {
	setupChannelBudgetLedgerTest(t)

	now := time.Date(2026, 12, 14, 15, 0, 0, 0, time.FixedZone("CST", 8*3600))
	restoreNow := SetChannelQuotaNowFunc(func() time.Time { return now.UTC() })
	defer restoreNow()

	setting := dto.ChannelSettings{
		BudgetCurrency:              "CNY",
		BudgetCapTotal:              30,
		BudgetStopThreshold:         28,
		BudgetInputPricePerMillion:  2,
		BudgetOutputPricePerMillion: 8,
	}
	ch := Channel{
		Name:   "fail-closed-db-err",
		Type:   1,
		Key:    "k",
		Status: common.ChannelStatusEnabled,
		Models: "deepseek-v4-flash",
		Group:  "default",
	}
	ch.SetSetting(setting)
	require.NoError(t, ch.Insert())

	res1, err := RecordChannelConservativeBudgetUsage(ch.Id, ch.Name, setting, 1_000_000, 1_000_000, false)
	require.NoError(t, err)
	assert.Equal(t, int64(10_000_000), res1.Ledger.AccumulatedCostMicros)

	ResetAllChannelQuotaCapStates()

	var tripNotifies atomic.Int32
	RegisterChannelGuardTripHandler(func(channelID int, channelName string, kind ChannelGuardTripKind, reason string) {
		tripNotifies.Add(1)
	})

	// Simulate transient DB table unavailability
	require.NoError(t, DB.Exec("ALTER TABLE channel_budget_ledgers RENAME TO channel_budget_ledgers_bak").Error)
	restored := false
	t.Cleanup(func() {
		if !restored {
			_ = DB.Exec("ALTER TABLE channel_budget_ledgers_bak RENAME TO channel_budget_ledgers").Error
		}
	})

	blocked, reason, kind := CheckChannelGuard(&ch)
	assert.True(t, blocked, "DB seed error must fail closed")
	assert.Equal(t, ChannelGuardTripLedgerError, kind)
	assert.Contains(t, reason, "预算账本读取失败")
	assert.Equal(t, int32(0), tripNotifies.Load(), "transient ledger error must not permanently disable channel")

	// Failed persist while unseeded must return error and must NOT reset historical ledger once DB recovers
	resErr, recordErr := RecordChannelConservativeBudgetUsage(ch.Id, ch.Name, setting, 1_000_000, 0, false)
	require.Error(t, recordErr)
	require.NotNil(t, resErr)

	require.NoError(t, DB.Exec("ALTER TABLE channel_budget_ledgers_bak RENAME TO channel_budget_ledgers").Error)
	restored = true

	// Recovery must read back the untouched 10 CNY row cleanly
	ResetAllChannelQuotaCapStates()
	blockedAfter, _, kindAfter := CheckChannelGuard(&ch)
	assert.False(t, blockedAfter)
	assert.Equal(t, ChannelGuardTripNone, kindAfter)

	ledger, err := GetChannelBudgetLedger(ch.Id)
	require.NoError(t, err)
	assert.Equal(t, int64(10_000_000), ledger.AccumulatedCostMicros)
	assert.Equal(t, int64(1), ledger.TotalRequests)
}

func TestChannelBudgetAtomicIncrementAcrossExternalWriters(t *testing.T) {
	setupChannelBudgetLedgerTest(t)

	setting := dto.ChannelSettings{
		BudgetCurrency:              "CNY",
		BudgetCapTotal:              30,
		BudgetStopThreshold:         28,
		BudgetInputPricePerMillion:  2,
		BudgetOutputPricePerMillion: 8,
	}
	ch := Channel{
		Name:   "multi-slot-atomic",
		Type:   1,
		Key:    "k",
		Status: common.ChannelStatusEnabled,
		Models: "deepseek-v4-flash",
		Group:  "default",
	}
	ch.SetSetting(setting)
	require.NoError(t, ch.Insert())

	_, err := RecordChannelConservativeBudgetUsage(ch.Id, ch.Name, setting, 1_000_000, 1_000_000, false) // 10 CNY
	require.NoError(t, err)

	// Simulate another SO_REUSEPORT process writing +5 CNY directly to SQLite while our memory cache stays stale at 10 CNY
	require.NoError(t, DB.Exec(
		"UPDATE channel_budget_ledgers SET accumulated_cost_micros = accumulated_cost_micros + ?, total_requests = total_requests + 1 WHERE channel_id = ?",
		5_000_000, ch.Id,
	).Error)

	res, err := RecordChannelConservativeBudgetUsage(ch.Id, ch.Name, setting, 1_500_000, 0, false) // +3 CNY
	require.NoError(t, err)
	assert.Equal(t, int64(18_000_000), res.Ledger.AccumulatedCostMicros, "atomic SQL increment must preserve external writer delta")
	assert.Equal(t, int64(3), res.Ledger.TotalRequests)

	ResetAllChannelQuotaCapStates()
	ledger, err := GetChannelBudgetLedger(ch.Id)
	require.NoError(t, err)
	assert.Equal(t, int64(18_000_000), ledger.AccumulatedCostMicros)
	assert.Equal(t, int64(3), ledger.TotalRequests)
}

func TestChannelBudgetConcurrentRecordsAndInvalidationsNoLostUpdates(t *testing.T) {
	setupChannelBudgetLedgerTest(t)

	sqlDB, err := DB.DB()
	require.NoError(t, err)
	sqlDB.SetMaxOpenConns(1)

	setting := dto.ChannelSettings{
		BudgetCurrency:              "CNY",
		BudgetCapTotal:              100,
		BudgetStopThreshold:         90,
		BudgetInputPricePerMillion:  2,
		BudgetOutputPricePerMillion: 8,
	}
	ch := Channel{
		Name:   "concurrent-ledger",
		Type:   1,
		Key:    "k",
		Status: common.ChannelStatusEnabled,
		Models: "deepseek-v4-flash",
		Group:  "default",
	}
	ch.SetSetting(setting)
	require.NoError(t, ch.Insert())

	const workers = 15
	const iterations = 3
	var wg sync.WaitGroup
	errs := make(chan error, workers*iterations)

	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range iterations {
				if _, recErr := RecordChannelConservativeBudgetUsage(ch.Id, ch.Name, setting, 100_000, 100_000, false); recErr != nil {
					errs <- recErr
				}
			}
		}()
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		for range 25 {
			InvalidateChannelBudgetLedgerState(ch.Id)
			time.Sleep(time.Millisecond)
		}
	}()
	wg.Wait()
	close(errs)
	for recErr := range errs {
		require.NoError(t, recErr)
	}

	InvalidateChannelBudgetLedgerState(ch.Id)
	ledger, err := GetChannelBudgetLedger(ch.Id)
	require.NoError(t, err)
	// Each call: 100k*2 + 100k*8 = 1,000,000 micros (1 CNY)
	assert.Equal(t, int64(workers*iterations), ledger.TotalRequests)
	assert.Equal(t, int64(workers*iterations)*1_000_000, ledger.AccumulatedCostMicros)
}

func TestChannelBudgetThresholdRaiseClearsTripAndRetripsFreshly(t *testing.T) {
	setupChannelBudgetLedgerTest(t)

	t0 := time.Date(2026, 12, 14, 10, 0, 0, 0, time.UTC)
	now := t0
	restoreNow := SetChannelQuotaNowFunc(func() time.Time { return now })
	defer restoreNow()

	setting1 := dto.ChannelSettings{
		BudgetCurrency:              "CNY",
		BudgetCapTotal:              30,
		BudgetStopThreshold:         28,
		BudgetInputPricePerMillion:  2,
		BudgetOutputPricePerMillion: 8,
	}
	ch := Channel{
		Name:   "recharge-channel",
		Type:   1,
		Key:    "k",
		Status: common.ChannelStatusEnabled,
		Models: "deepseek-v4-flash",
		Group:  "default",
	}
	ch.SetSetting(setting1)
	require.NoError(t, ch.Insert())

	resTrip1, err := RecordChannelConservativeBudgetUsage(ch.Id, ch.Name, setting1, 2_000_000, 3_000_000, false) // 4 + 24 = 28 CNY
	require.NoError(t, err)
	assert.True(t, resTrip1.Tripped)
	assert.True(t, resTrip1.JustTripped)
	assert.Equal(t, t0.Unix(), resTrip1.Ledger.TrippedAt)
	assert.Contains(t, resTrip1.Reason, "30 元预算已用尽")

	// Recharge / raise limit to cap 60, stop 58
	now = t0.Add(time.Hour)
	setting2 := setting1
	setting2.BudgetCapTotal = 60
	setting2.BudgetStopThreshold = 58
	ch.SetSetting(setting2)

	// Next small request below new threshold clears stale trip metadata
	resUnder, err := RecordChannelConservativeBudgetUsage(ch.Id, ch.Name, setting2, 500_000, 0, false) // +1 -> 29 CNY
	require.NoError(t, err)
	assert.False(t, resUnder.Tripped)
	assert.False(t, resUnder.JustTripped)
	assert.Equal(t, int64(0), resUnder.Ledger.TrippedAt)
	assert.Empty(t, resUnder.Ledger.TrippedReason)
	blocked, _, _ := CheckChannelGuard(&ch)
	assert.False(t, blocked)

	// Crossing new 58 CNY threshold records fresh TrippedAt and Reason
	now = t0.Add(2 * time.Hour)
	resTrip2, err := RecordChannelConservativeBudgetUsage(ch.Id, ch.Name, setting2, 500_000, 3_500_000, false) // +29 -> 58 CNY
	require.NoError(t, err)
	assert.True(t, resTrip2.Tripped)
	assert.True(t, resTrip2.JustTripped)
	assert.Equal(t, now.Unix(), resTrip2.Ledger.TrippedAt)
	assert.Contains(t, resTrip2.Reason, "60 元预算已用尽")
	assert.Contains(t, resTrip2.Reason, "58.00 元")

	// Jumping directly across a newly raised threshold on the very first request also overwrites stale trip info
	now = t0.Add(3 * time.Hour)
	setting3 := setting2
	setting3.BudgetCapTotal = 80
	setting3.BudgetStopThreshold = 60
	ch.SetSetting(setting3)
	resJump, err := RecordChannelConservativeBudgetUsage(ch.Id, ch.Name, setting3, 1_500_000, 0, false) // +3 -> 61 CNY >= 60
	require.NoError(t, err)
	assert.True(t, resJump.Tripped)
	assert.True(t, resJump.JustTripped)
	assert.Equal(t, now.Unix(), resJump.Ledger.TrippedAt)
	assert.Contains(t, resJump.Reason, "80 元预算已用尽")
	assert.Contains(t, resJump.Reason, "60.00 元")
}

func TestChannelDeleteCleansBudgetLedgerOnAllPaths(t *testing.T) {
	setupChannelBudgetLedgerTest(t)

	setting := dto.ChannelSettings{
		BudgetCurrency:              "CNY",
		BudgetCapTotal:              30,
		BudgetStopThreshold:         28,
		BudgetInputPricePerMillion:  2,
		BudgetOutputPricePerMillion: 8,
	}
	makeChannel := func(name string, status int) Channel {
		c := Channel{
			Name:   name,
			Type:   1,
			Key:    "k",
			Status: status,
			Models: "deepseek-v4-flash",
			Group:  "default",
		}
		c.SetSetting(setting)
		require.NoError(t, c.Insert())
		_, err := RecordChannelConservativeBudgetUsage(c.Id, c.Name, setting, 2_000_000, 3_000_000, false) // tripped 28 CNY
		require.NoError(t, err)
		return c
	}

	cDelete := makeChannel("single-delete", common.ChannelStatusEnabled)
	cBatch := makeChannel("batch-delete", common.ChannelStatusEnabled)
	cDisabled := makeChannel("disabled-delete", common.ChannelStatusManuallyDisabled)

	require.NoError(t, cDelete.Delete())
	_, err := BatchDeleteChannels([]int{cBatch.Id})
	require.NoError(t, err)
	deletedCount, err := DeleteDisabledChannel()
	require.NoError(t, err)
	assert.Equal(t, int64(1), deletedCount)

	var count int64
	require.NoError(t, DB.Model(&ChannelBudgetLedger{}).Where("channel_id IN ?", []int{cDelete.Id, cBatch.Id, cDisabled.Id}).Count(&count).Error)
	assert.Zero(t, count, "all three channel deletion paths must delete channel_budget_ledgers rows")

	// Reusing a deleted channel ID (common in SQLite without AUTOINCREMENT) must start clean at 0
	reused := Channel{
		Id:     cDelete.Id,
		Name:   "reused-id-channel",
		Type:   1,
		Key:    "k",
		Status: common.ChannelStatusEnabled,
		Models: "deepseek-v4-flash",
		Group:  "default",
	}
	reused.SetSetting(setting)
	require.NoError(t, reused.Insert())

	blocked, _, kind := CheckChannelGuard(&reused)
	assert.False(t, blocked)
	assert.Equal(t, ChannelGuardTripNone, kind)
	freshLedger, err := GetChannelBudgetLedger(reused.Id)
	require.NoError(t, err)
	assert.Zero(t, freshLedger.AccumulatedCostMicros)
}
