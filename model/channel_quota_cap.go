package model

import (
	"fmt"
	"math"
	"sync"
	"time"

	"github.com/dengyie/apihub/common"
	kitdto "github.com/dengyie/apihub/relaykit/dto"
)

type channelQuotaState struct {
	mu              sync.Mutex
	totalSeeded     bool
	totalUsed       int64
	monthlySeeded   bool
	resetDay        int
	periodStart     int64
	nextPeriodStart int64
	monthlyUsed     int64
	loggedTotalCap  bool
	loggedMonthCap  bool
}

var (
	channelQuotaStates  sync.Map // map[int]*channelQuotaState
	channelQuotaNowFunc = func() time.Time { return time.Now().UTC() }
)

// BillingPeriodBoundsUTC 计算指定 UTC 时间在每月 resetDay（1~28，越界默认 1）00:00:00
// 切分下的当前账单周期区间 [startUnix, nextStartUnix)。
func BillingPeriodBoundsUTC(now time.Time, resetDay int) (int64, int64) {
	utc := now.UTC()
	if resetDay < kitdto.MinChannelQuotaResetDay || resetDay > kitdto.MaxChannelQuotaResetDay {
		resetDay = kitdto.MinChannelQuotaResetDay
	}
	y, m, _ := utc.Date()
	thisMonthReset := time.Date(y, m, resetDay, 0, 0, 0, 0, time.UTC)
	if utc.Before(thisMonthReset) {
		prevStart := time.Date(y, m-1, resetDay, 0, 0, 0, 0, time.UTC)
		return prevStart.Unix(), thisMonthReset.Unix()
	}
	nextStart := time.Date(y, m+1, resetDay, 0, 0, 0, 0, time.UTC)
	return thisMonthReset.Unix(), nextStart.Unix()
}

func quotaLimitFromUSD(usd float64) int64 {
	if usd <= 0 || math.IsNaN(usd) || math.IsInf(usd, 0) || common.QuotaPerUnit <= 0 {
		return 0
	}
	limit := int64(math.Round(usd * common.QuotaPerUnit))
	if limit < 1 {
		limit = 1
	}
	return limit
}

func getOrCreateChannelQuotaState(channelID int) *channelQuotaState {
	if existing, ok := channelQuotaStates.Load(channelID); ok {
		return existing.(*channelQuotaState)
	}
	created := &channelQuotaState{}
	actual, _ := channelQuotaStates.LoadOrStore(channelID, created)
	return actual.(*channelQuotaState)
}

func seedChannelTotalUsedFromDB(ch *Channel) int64 {
	if ch == nil {
		return 0
	}
	if DB != nil && ch.Id > 0 {
		var row struct {
			UsedQuota int64
		}
		res := DB.Model(&Channel{}).Select("used_quota").Where("id = ?", ch.Id).Limit(1).Find(&row)
		if res.Error == nil && res.RowsAffected > 0 {
			return row.UsedQuota
		}
	}
	return ch.UsedQuota
}

func seedChannelMonthlyUsedFromDB(channelID int, periodStart, nextPeriodStart int64) int64 {
	db := LOG_DB
	if db == nil {
		db = DB
	}
	if db == nil || channelID <= 0 {
		return 0
	}
	var sum int64
	err := db.Table("logs").
		Select("COALESCE(SUM(quota), 0)").
		Where("channel_id = ? AND type = ? AND created_at >= ? AND created_at < ?", channelID, LogTypeConsume, periodStart, nextPeriodStart).
		Scan(&sum).Error
	if err != nil {
		common.SysError(fmt.Sprintf("channel #%d monthly quota seed query failed: %v", channelID, err))
		return 0
	}
	return sum
}

// IsChannelQuotaExhausted 判断渠道是否已触达累计总额度硬上限（max_quota_usd）、当前账单月
// 硬上限（monthly_quota_usd）、有效期截止时间（expires_at）或本地保守预算熔断阈值
// （budget_stop_threshold）。未配置任一限制的渠道走无锁快路径直接返回 false。
func IsChannelQuotaExhausted(ch *Channel) bool {
	blocked, _, _ := CheckChannelGuard(ch)
	return blocked
}

func isChannelUSDQuotaExhausted(ch *Channel, setting kitdto.ChannelSettings) bool {
	if ch == nil {
		return false
	}
	if setting.MaxQuotaUSD <= 0 && setting.MonthlyQuotaUSD <= 0 {
		return false
	}
	if common.QuotaPerUnit <= 0 {
		return false
	}

	state := getOrCreateChannelQuotaState(ch.Id)
	state.mu.Lock()
	defer state.mu.Unlock()

	if setting.MaxQuotaUSD > 0 {
		if !state.totalSeeded {
			state.totalUsed = seedChannelTotalUsedFromDB(ch)
			state.totalSeeded = true
		}
		maxQuota := quotaLimitFromUSD(setting.MaxQuotaUSD)
		if maxQuota > 0 && state.totalUsed >= maxQuota {
			if !state.loggedTotalCap {
				state.loggedTotalCap = true
				common.SysLog(fmt.Sprintf(
					"channel #%d reached max_quota_usd cap (used=$%.4f >= cap=$%.4f), skipping in routing",
					ch.Id, float64(state.totalUsed)/common.QuotaPerUnit, setting.MaxQuotaUSD,
				))
			}
			return true
		}
		state.loggedTotalCap = false
	}

	if setting.MonthlyQuotaUSD > 0 {
		resetDay := setting.NormalizedQuotaResetDay()
		periodStart, nextPeriodStart := BillingPeriodBoundsUTC(channelQuotaNowFunc(), resetDay)
		if !state.monthlySeeded || state.resetDay != resetDay || state.periodStart != periodStart {
			state.monthlyUsed = seedChannelMonthlyUsedFromDB(ch.Id, periodStart, nextPeriodStart)
			state.resetDay = resetDay
			state.periodStart = periodStart
			state.nextPeriodStart = nextPeriodStart
			state.monthlySeeded = true
			state.loggedMonthCap = false
		}
		monthlyMax := quotaLimitFromUSD(setting.MonthlyQuotaUSD)
		if monthlyMax > 0 && state.monthlyUsed >= monthlyMax {
			if !state.loggedMonthCap {
				state.loggedMonthCap = true
				common.SysLog(fmt.Sprintf(
					"channel #%d reached monthly_quota_usd cap (monthly_used=$%.4f >= cap=$%.4f, reset_day=%d), pausing until %s",
					ch.Id, float64(state.monthlyUsed)/common.QuotaPerUnit, setting.MonthlyQuotaUSD, resetDay,
					time.Unix(nextPeriodStart, 0).UTC().Format(time.RFC3339),
				))
			}
			return true
		}
		state.loggedMonthCap = false
	}

	return false
}

// RecordChannelQuotaUsage 在每次渠道额度结算或退费时同步更新内存额度上限计数器，
// 确保即使开启 BatchUpdateEnabled 或 MemoryCacheEnabled 也能零延迟触发硬上限拦截。
func RecordChannelQuotaUsage(channelID int, delta int64) {
	if channelID <= 0 || delta == 0 {
		return
	}
	existing, ok := channelQuotaStates.Load(channelID)
	if !ok {
		return
	}
	state := existing.(*channelQuotaState)
	state.mu.Lock()
	defer state.mu.Unlock()

	if state.totalSeeded {
		state.totalUsed += delta
	}
	if state.monthlySeeded {
		nowUnix := channelQuotaNowFunc().Unix()
		if nowUnix >= state.periodStart && nowUnix < state.nextPeriodStart {
			state.monthlyUsed += delta
		} else {
			state.monthlySeeded = false
		}
	}
}

// InvalidateChannelQuotaCapState 在渠道编辑、重置已用额度或删除时失效内存快照，
// 下次选路重新从数据库读取最新基线。
func InvalidateChannelQuotaCapState(channelID int) {
	if channelID <= 0 {
		return
	}
	channelQuotaStates.Delete(channelID)
	InvalidateChannelBudgetLedgerState(channelID)
}

// ResetAllChannelQuotaCapStates 清空全部渠道额度状态缓存（供测试隔离使用）。
func ResetAllChannelQuotaCapStates() {
	channelQuotaStates.Range(func(key, _ any) bool {
		channelQuotaStates.Delete(key)
		return true
	})
	ResetAllChannelBudgetLedgerStates()
}
