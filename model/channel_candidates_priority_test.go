package model

import (
	"testing"
	"time"

	"github.com/dengyie/apihub/common"
	"github.com/dengyie/apihub/loadbalancer"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestChannelCandidatesRespectPrioritySchedule(t *testing.T) {
	loc, err := time.LoadLocation("Asia/Shanghai")
	require.NoError(t, err)

	prevPolicy := loadbalancer.GetPolicy()
	loadbalancer.SetPolicy(&loadbalancer.Policy{
		Enabled: true,
		Channels: map[int]loadbalancer.ChannelPolicy{
			90: {
				MaxInflight: 1,
				PrioritySchedules: []loadbalancer.PrioritySchedule{
					{Start: "00:00", End: "06:00", Priority: 10},
				},
			},
			319: {
				PrioritySchedules: []loadbalancer.PrioritySchedule{
					{Days: []string{"sat", "sun"}, Start: "00:00", End: "24:00", Priority: 10},
				},
			},
		},
	})
	t.Cleanup(func() {
		loadbalancer.SetPolicy(prevPolicy)
	})

	currentNow := time.Date(2026, 12, 4, 2, 0, 0, 0, loc)
	restoreClock := loadbalancer.SetPriorityClockForTest(func() time.Time {
		return currentNow
	})
	t.Cleanup(restoreClock)

	ch90 := &Channel{
		Id:       90,
		Status:   common.ChannelStatusEnabled,
		Priority: common.GetPointer(int64(8)),
		Weight:   common.GetPointer(uint(20)),
	}
	ch91 := &Channel{
		Id:       91,
		Status:   common.ChannelStatusEnabled,
		Priority: common.GetPointer(int64(9)),
		Weight:   common.GetPointer(uint(10)),
	}
	candidates := &ChannelCandidates{channels: []*Channel{ch90, ch91}}

	// 凌晨 02:00（免费窗口内）：#90 生效优先级提升到 10，压过 #91（9），但数据库原始 Priority 仍为 8。
	top, ok := candidates.TopAvailablePriority(nil, "deepseek-v4-flash")
	require.True(t, ok)
	assert.Equal(t, int64(10), top)
	picked := candidates.Pick(0, nil, "")
	require.NotNil(t, picked)
	assert.Equal(t, 90, picked.Id)
	assert.Equal(t, int64(8), ch90.GetPriority())

	// 白天 06:00（离开窗口）：#90 自动回落到 8，由 #91（9）居首。
	currentNow = time.Date(2026, 12, 4, 6, 0, 0, 0, loc)
	top, ok = candidates.TopAvailablePriority(nil, "deepseek-v4-flash")
	require.True(t, ok)
	assert.Equal(t, int64(9), top)
	picked = candidates.Pick(0, nil, "")
	require.NotNil(t, picked)
	assert.Equal(t, 91, picked.Id)
	assert.Equal(t, int64(8), ch90.GetPriority())

	// #319 hyb-gpt 周末全天提权场景：周六晚 20:00 -> 优先级 10 压过 P9 渠道；周一晚 20:00 -> 回落 P8。
	ch319 := &Channel{
		Id:       319,
		Status:   common.ChannelStatusEnabled,
		Priority: common.GetPointer(int64(8)),
		Weight:   common.GetPointer(uint(0)),
	}
	gptCandidates := &ChannelCandidates{channels: []*Channel{ch319, ch91}}

	currentNow = time.Date(2026, 12, 5, 20, 0, 0, 0, loc) // Saturday evening
	top, ok = gptCandidates.TopAvailablePriority(nil, "gpt-5.6-sol")
	require.True(t, ok)
	assert.Equal(t, int64(10), top)
	picked = gptCandidates.Pick(0, nil, "")
	require.NotNil(t, picked)
	assert.Equal(t, 319, picked.Id)
	assert.Equal(t, int64(8), ch319.GetPriority())

	currentNow = time.Date(2026, 12, 7, 20, 0, 0, 0, loc) // Monday evening
	top, ok = gptCandidates.TopAvailablePriority(nil, "gpt-5.6-sol")
	require.True(t, ok)
	assert.Equal(t, int64(9), top)
	picked = gptCandidates.Pick(0, nil, "")
	require.NotNil(t, picked)
	assert.Equal(t, 91, picked.Id)
	assert.Equal(t, int64(8), ch319.GetPriority())
}
