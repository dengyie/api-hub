package model

import (
	"testing"
	"time"

	"github.com/dengyie/apihub/common"
	"github.com/dengyie/apihub/relaykit/dto"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func setupChannelQuotaCapTest(t *testing.T) {
	t.Helper()
	truncateTables(t)
	require.NoError(t, DB.Exec("DELETE FROM abilities").Error)
	require.NoError(t, DB.Exec("DELETE FROM channels").Error)
	require.NoError(t, DB.Exec("DELETE FROM logs").Error)
	ResetAllChannelQuotaCapStates()

	prevQuotaPerUnit := common.QuotaPerUnit
	prevMemCache := common.MemoryCacheEnabled
	prevBatch := common.BatchUpdateEnabled
	prevNow := channelQuotaNowFunc

	common.QuotaPerUnit = 500_000
	common.MemoryCacheEnabled = false
	common.BatchUpdateEnabled = false

	t.Cleanup(func() {
		common.QuotaPerUnit = prevQuotaPerUnit
		common.MemoryCacheEnabled = prevMemCache
		common.BatchUpdateEnabled = prevBatch
		channelQuotaNowFunc = prevNow
		ResetAllChannelQuotaCapStates()
	})
}

func TestBillingPeriodBoundsUTC(t *testing.T) {
	// Reset day 26: Dec 2, 2026 -> [Nov 26 2026, Dec 26 2026)
	start, next := BillingPeriodBoundsUTC(time.Date(2026, 12, 2, 4, 0, 0, 0, time.UTC), 26)
	assert.Equal(t, time.Date(2026, 11, 26, 0, 0, 0, 0, time.UTC).Unix(), start)
	assert.Equal(t, time.Date(2026, 12, 26, 0, 0, 0, 0, time.UTC).Unix(), next)

	// Reset day 26: Dec 26, 2026 00:00:00 -> [Dec 26 2026, Jan 26 2027)
	start, next = BillingPeriodBoundsUTC(time.Date(2026, 12, 26, 0, 0, 0, 0, time.UTC), 26)
	assert.Equal(t, time.Date(2026, 12, 26, 0, 0, 0, 0, time.UTC).Unix(), start)
	assert.Equal(t, time.Date(2027, 1, 26, 0, 0, 0, 0, time.UTC).Unix(), next)

	// Jan 10 with reset day 15 -> [Dec 15 prev year, Jan 15)
	start, next = BillingPeriodBoundsUTC(time.Date(2027, 1, 10, 12, 0, 0, 0, time.UTC), 15)
	assert.Equal(t, time.Date(2026, 12, 15, 0, 0, 0, 0, time.UTC).Unix(), start)
	assert.Equal(t, time.Date(2027, 1, 15, 0, 0, 0, 0, time.UTC).Unix(), next)

	// Default reset day (0 -> 1)
	start, next = BillingPeriodBoundsUTC(time.Date(2026, 2, 28, 23, 59, 59, 0, time.UTC), 0)
	assert.Equal(t, time.Date(2026, 2, 1, 0, 0, 0, 0, time.UTC).Unix(), start)
	assert.Equal(t, time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC).Unix(), next)
}

func TestMaxQuotaUSDBlocksInDBAndMemoryCacheModes(t *testing.T) {
	setupChannelQuotaCapTest(t)
	priorityHigh := int64(10)
	priorityFallback := int64(5)

	capped := Channel{
		Name:      "capped-ultra",
		Type:      1,
		Key:       "sk-1",
		Status:    common.ChannelStatusEnabled,
		Models:    "gemini-4-carbon",
		Group:     "default",
		Priority:  &priorityHigh,
		UsedQuota: 44_000_000, // $88 used (< $90 cap)
	}
	capped.SetSetting(dto.ChannelSettings{MaxQuotaUSD: 90})
	require.NoError(t, capped.Insert())

	fallback := Channel{
		Name:     "fallback-ch",
		Type:     1,
		Key:      "sk-2",
		Status:   common.ChannelStatusEnabled,
		Models:   "gemini-4-carbon",
		Group:    "default",
		Priority: &priorityFallback,
	}
	require.NoError(t, fallback.Insert())

	for _, memCache := range []bool{false, true} {
		common.MemoryCacheEnabled = memCache
		if memCache {
			InitChannelCache()
		}
		candidates, err := GetChannelCandidates("default", "gemini-4-carbon", nil)
		require.NoError(t, err)
		picked := candidates.Pick(0, nil, "")
		require.NotNil(t, picked)
		assert.Equal(t, capped.Id, picked.Id, "memCache=%v should pick under-cap channel", memCache)
	}

	// Simulate BatchUpdateEnabled=true so DB isn't even flushed yet — cap must STILL trip immediately!
	common.MemoryCacheEnabled = true
	common.BatchUpdateEnabled = true
	InitChannelCache()

	// Seed tracker first, then add $2.50 (1_250_000 quota) -> $90.50 >= $90.00
	assert.False(t, IsChannelQuotaExhausted(&capped))
	RecordChannelQuotaUsage(capped.Id, 1_250_000)
	assert.True(t, IsChannelQuotaExhausted(&capped))

	candidates, err := GetChannelCandidates("default", "gemini-4-carbon", nil)
	require.NoError(t, err)
	picked := candidates.Pick(0, nil, "")
	require.NotNil(t, picked)
	assert.Equal(t, fallback.Id, picked.Id, "exhausted channel must be skipped immediately")

	// Task refund (-1_000_000 -> $88.50) restores eligibility
	RecordChannelQuotaUsage(capped.Id, -1_000_000)
	assert.False(t, IsChannelQuotaExhausted(&capped))
}

func TestMonthlyQuotaUSDRollsOverAutomaticallyOnResetDay(t *testing.T) {
	setupChannelQuotaCapTest(t)

	now := time.Date(2026, 12, 2, 10, 0, 0, 0, time.UTC)
	channelQuotaNowFunc = func() time.Time { return now }

	priority := int64(9)
	ch := Channel{
		Name:     "gcp-ultra-monthly",
		Type:     24,
		Key:      "AIza-test",
		Status:   common.ChannelStatusEnabled,
		Models:   "gemini-4-neon",
		Group:    "default",
		Priority: &priority,
	}
	ch.SetSetting(dto.ChannelSettings{MonthlyQuotaUSD: 90, QuotaResetDay: 26})
	require.NoError(t, ch.Insert())

	logDB := LOG_DB
	if logDB == nil {
		logDB = DB
	}
	// Prior period log (Nov 25 < Nov 26 reset) must NOT count
	require.NoError(t, logDB.Create(&Log{
		ChannelId: ch.Id,
		Type:      LogTypeConsume,
		Quota:     50_000_000, // $100 in previous billing cycle
		CreatedAt: time.Date(2026, 11, 25, 23, 59, 0, 0, time.UTC).Unix(),
	}).Error)
	// Current period log (Dec 1 >= Nov 26 reset): $89 used
	require.NoError(t, logDB.Create(&Log{
		ChannelId: ch.Id,
		Type:      LogTypeConsume,
		Quota:     44_500_000, // $89
		CreatedAt: time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC).Unix(),
	}).Error)

	assert.False(t, IsChannelQuotaExhausted(&ch), "$89 < $90 should still be available")

	// Consume $1.20 -> $90.20 >= $90.00 -> immediately paused!
	UpdateChannelUsedQuota(ch.Id, 600_000)
	assert.True(t, IsChannelQuotaExhausted(&ch), "$90.20 >= $90 must pause channel")

	// Advance clock to Dec 26 00:00:01 UTC (next billing reset!) -> auto-recovers with 0 manual intervention!
	now = time.Date(2026, 12, 26, 0, 0, 1, 0, time.UTC)
	assert.False(t, IsChannelQuotaExhausted(&ch), "new billing period must automatically unblock channel")
}
