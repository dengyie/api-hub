package loadbalancer

import (
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestPriorityScheduleWindowsAndValidation(t *testing.T) {
	shanghai := shanghaiLocation()
	p := &Policy{
		Enabled: true,
		Channels: map[int]ChannelPolicy{
			90: {
				MaxInflight: 1,
				PrioritySchedules: []PrioritySchedule{
					{Start: "00:00", End: "06:00", Priority: 10},
				},
			},
			91: {
				PrioritySchedules: []PrioritySchedule{
					{Start: "22:00", End: "06:00", Priority: 10},
				},
			},
			92: {
				PrioritySchedules: []PrioritySchedule{
					{Start: "18:00", End: "24:00", Priority: 9},
				},
			},
			93: {
				PrioritySchedules: []PrioritySchedule{
					{Start: "00:00", End: "06:00", Priority: 11},
					{Start: "02:00", End: "08:00", Priority: 12},
				},
			},
			94: {
				PrioritySchedules: []PrioritySchedule{
					{Start: "00:00", End: "06:00", Priority: 10, Timezone: "UTC"},
				},
			},
			95: {
				PrioritySchedules: []PrioritySchedule{
					{Start: "06:00", End: "06:00", Priority: 10},
					{Start: "25:00", End: "06:00", Priority: 10},
					{Start: "00:00", End: "06:00", Priority: 10, Timezone: "Invalid/Zone"},
					{Start: "00:00", End: "24:00", Priority: 10, Days: []string{"funday"}},
				},
			},
			319: {
				PrioritySchedules: []PrioritySchedule{
					{Days: []string{"sat", "sun"}, Start: "00:00", End: "24:00", Priority: 10},
				},
				CurfewOpenDays: []string{"sat", "sun"},
			},
			320: {
				PrioritySchedules: []PrioritySchedule{
					{Days: []string{"weekend"}, Start: "00:00", End: "24:00", Priority: 10},
					{Days: []string{"weekday"}, Start: "09:00", End: "18:00", Priority: 9},
				},
			},
			321: {
				PrioritySchedules: []PrioritySchedule{
					{Days: []string{"sat"}, Start: "22:00", End: "06:00", Priority: 10},
				},
			},
		},
	}
	p.compileSchedules()

	// #90 cpa-mulink: [00:00, 06:00) -> 10; 其余时段 -> base(8)
	assert.Equal(t, int64(10), p.ResolvePriorityAt(90, 8, time.Date(2026, 12, 4, 0, 0, 0, 0, shanghai)))
	assert.Equal(t, int64(10), p.ResolvePriorityAt(90, 8, time.Date(2026, 12, 4, 3, 30, 0, 0, shanghai)))
	assert.Equal(t, int64(10), p.ResolvePriorityAt(90, 8, time.Date(2026, 12, 4, 5, 59, 59, 0, shanghai)))
	assert.Equal(t, int64(8), p.ResolvePriorityAt(90, 8, time.Date(2026, 12, 4, 6, 0, 0, 0, shanghai)))
	assert.Equal(t, int64(8), p.ResolvePriorityAt(90, 8, time.Date(2026, 12, 4, 12, 0, 0, 0, shanghai)))
	assert.Equal(t, int64(8), p.ResolvePriorityAt(90, 8, time.Date(2026, 12, 4, 23, 59, 59, 0, shanghai)))

	// 跨午夜区间 [22:00, 06:00)
	assert.Equal(t, int64(10), p.ResolvePriorityAt(91, 7, time.Date(2026, 12, 4, 22, 0, 0, 0, shanghai)))
	assert.Equal(t, int64(10), p.ResolvePriorityAt(91, 7, time.Date(2026, 12, 4, 23, 59, 0, 0, shanghai)))
	assert.Equal(t, int64(10), p.ResolvePriorityAt(91, 7, time.Date(2026, 12, 4, 2, 15, 0, 0, shanghai)))
	assert.Equal(t, int64(7), p.ResolvePriorityAt(91, 7, time.Date(2026, 12, 4, 6, 0, 0, 0, shanghai)))
	assert.Equal(t, int64(7), p.ResolvePriorityAt(91, 7, time.Date(2026, 12, 4, 21, 59, 0, 0, shanghai)))

	// "24:00" 结束时刻
	assert.Equal(t, int64(9), p.ResolvePriorityAt(92, 5, time.Date(2026, 12, 4, 23, 59, 59, 0, shanghai)))
	assert.Equal(t, int64(5), p.ResolvePriorityAt(92, 5, time.Date(2026, 12, 4, 0, 0, 0, 0, shanghai)))

	// 多段重叠：首条命中优先
	assert.Equal(t, int64(11), p.ResolvePriorityAt(93, 5, time.Date(2026, 12, 4, 4, 0, 0, 0, shanghai)))
	assert.Equal(t, int64(12), p.ResolvePriorityAt(93, 5, time.Date(2026, 12, 4, 6, 30, 0, 0, shanghai)))

	// 显式 UTC 时区：上海 08:30 == UTC 00:30
	assert.Equal(t, int64(10), p.ResolvePriorityAt(94, 5, time.Date(2026, 12, 4, 8, 30, 0, 0, shanghai)))
	assert.Equal(t, int64(5), p.ResolvePriorityAt(94, 5, time.Date(2026, 12, 4, 15, 0, 0, 0, shanghai)))

	// #319 hyb-gpt 周末全天提权：2026-12-04 周五，12-05 周六，12-06 周日，12-07 周一
	assert.Equal(t, int64(8), p.ResolvePriorityAt(319, 8, time.Date(2026, 12, 4, 23, 59, 0, 0, shanghai)))
	assert.Equal(t, int64(10), p.ResolvePriorityAt(319, 8, time.Date(2026, 12, 5, 0, 0, 0, 0, shanghai)))
	assert.Equal(t, int64(10), p.ResolvePriorityAt(319, 8, time.Date(2026, 12, 5, 23, 59, 0, 0, shanghai)))
	assert.Equal(t, int64(10), p.ResolvePriorityAt(319, 8, time.Date(2026, 12, 6, 20, 0, 0, 0, shanghai)))
	assert.Equal(t, int64(8), p.ResolvePriorityAt(319, 8, time.Date(2026, 12, 7, 0, 0, 0, 0, shanghai)))

	// weekend / weekday 关键字语义
	assert.Equal(t, int64(9), p.ResolvePriorityAt(320, 8, time.Date(2026, 12, 4, 12, 0, 0, 0, shanghai)))
	assert.Equal(t, int64(8), p.ResolvePriorityAt(320, 8, time.Date(2026, 12, 4, 20, 0, 0, 0, shanghai)))
	assert.Equal(t, int64(10), p.ResolvePriorityAt(320, 8, time.Date(2026, 12, 6, 20, 0, 0, 0, shanghai)))

	// 跨午夜区间 + 指定起始日 Days=["sat"]：周六 23:00 命中、周日 02:00 仍属于周六起算的夜间窗口、周日 23:00 不命中
	assert.Equal(t, int64(10), p.ResolvePriorityAt(321, 7, time.Date(2026, 12, 5, 23, 0, 0, 0, shanghai)))
	assert.Equal(t, int64(10), p.ResolvePriorityAt(321, 7, time.Date(2026, 12, 6, 2, 0, 0, 0, shanghai)))
	assert.Equal(t, int64(7), p.ResolvePriorityAt(321, 7, time.Date(2026, 12, 6, 23, 0, 0, 0, shanghai)))

	// 非法配置全部 fail-closed 回退 basePriority
	assert.Equal(t, int64(8), p.ResolvePriorityAt(95, 8, time.Date(2026, 12, 4, 3, 0, 0, 0, shanghai)))

	// Policy 禁用时直接回落 basePriority
	disabled := &Policy{Enabled: false, Channels: p.Channels}
	assert.Equal(t, int64(8), disabled.ResolvePriorityAt(90, 8, time.Date(2026, 12, 4, 3, 0, 0, 0, shanghai)))
}

func TestCurfewEndTimeForChannelWeekendOpenDays(t *testing.T) {
	shanghai := shanghaiLocation()
	prevPolicy := GetPolicy()
	SetPolicy(&Policy{
		Enabled: true,
		Channels: map[int]ChannelPolicy{
			319: {
				CurfewOpenDays: []string{"sat", "sun"},
			},
		},
	})
	t.Cleanup(func() {
		SetPolicy(prevPolicy)
	})

	curfewErr := newTextError("当前分组本时段不可调用，可调用时段为：09:00~18:00", http.StatusForbidden)

	// 周五凌晨 02:00 -> 周五 09:00（未跨入周六，保持 09:00）
	friDawn := time.Date(2026, 12, 4, 2, 0, 0, 0, shanghai)
	assert.Equal(t, time.Date(2026, 12, 4, 9, 0, 0, 0, shanghai), CurfewEndTimeForChannel(319, curfewErr, friDawn))

	// 周五晚 20:00 -> 原本算得周六 09:00，因周六在 curfew_open_days 中，提前到周六 00:00 唤醒
	friNight := time.Date(2026, 12, 4, 20, 0, 0, 0, shanghai)
	assert.Equal(t, time.Date(2026, 12, 5, 0, 0, 0, 0, shanghai), CurfewEndTimeForChannel(319, curfewErr, friNight))

	// 周六 00:02 时钟微小偏差保护 -> 短避让 2 分钟至 00:04，不得睡到 09:00
	satSkew := time.Date(2026, 12, 5, 0, 2, 0, 0, shanghai)
	assert.Equal(t, satSkew.Add(2*time.Minute), CurfewEndTimeForChannel(319, curfewErr, satSkew))

	// 周日 23:55 -> 周一非全天开放日，正常睡到周一 09:00
	sunNight := time.Date(2026, 12, 6, 23, 55, 0, 0, shanghai)
	assert.Equal(t, time.Date(2026, 12, 7, 9, 0, 0, 0, shanghai), CurfewEndTimeForChannel(319, curfewErr, sunNight))

	// 周一 20:00 -> 周二 09:00
	monNight := time.Date(2026, 12, 7, 20, 0, 0, 0, shanghai)
	assert.Equal(t, time.Date(2026, 12, 8, 9, 0, 0, 0, shanghai), CurfewEndTimeForChannel(319, curfewErr, monNight))
}

func TestPriorityScheduleYAMLRoundTripAndReload(t *testing.T) {
	shanghai := shanghaiLocation()
	tmpDir := t.TempDir()
	yamlPath := filepath.Join(tmpDir, "loadbalancer.yaml")
	content := `enabled: true
max_retries: 5
channels:
  90:
    max_inflight: 1
    priority_schedules:
      - start: "00:00"
        end: "06:00"
        priority: 10
  319:
    priority_schedules:
      - days:
          - sat
          - sun
        start: "00:00"
        end: "24:00"
        priority: 10
    curfew_open_days:
      - sat
      - sun
`
	require.NoError(t, os.WriteFile(yamlPath, []byte(content), 0o600))

	prevPolicy := GetPolicy()
	policyMu.Lock()
	prevPath := policyPath
	prevMtime := policyMtime
	policyPath = yamlPath
	policyMu.Unlock()
	t.Cleanup(func() {
		policyMu.Lock()
		policyPath = prevPath
		policyMtime = prevMtime
		policyMu.Unlock()
		SetPolicy(prevPolicy)
	})

	require.NoError(t, reload())

	loaded := GetPolicy()
	assert.Equal(t, 1, loaded.Resolve(90).MaxInflight)
	assert.Len(t, loaded.Resolve(90).PrioritySchedules, 1)
	assert.Equal(t, int64(10), EffectiveChannelPriorityAt(90, 8, time.Date(2026, 12, 4, 2, 0, 0, 0, shanghai)))
	assert.Equal(t, int64(8), EffectiveChannelPriorityAt(90, 8, time.Date(2026, 12, 4, 10, 0, 0, 0, shanghai)))

	assert.Equal(t, int64(10), EffectiveChannelPriorityAt(319, 8, time.Date(2026, 12, 5, 22, 0, 0, 0, shanghai)))
	assert.Equal(t, int64(8), EffectiveChannelPriorityAt(319, 8, time.Date(2026, 12, 4, 22, 0, 0, 0, shanghai)))
	curfewErr := newTextError("当前分组本时段不可调用，可调用时段为：09:00~18:00", http.StatusForbidden)
	assert.Equal(t, time.Date(2026, 12, 5, 0, 0, 0, 0, shanghai),
		CurfewEndTimeForChannel(319, curfewErr, time.Date(2026, 12, 4, 20, 0, 0, 0, shanghai)))
}
