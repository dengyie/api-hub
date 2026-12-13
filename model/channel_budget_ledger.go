package model

import (
	"fmt"
	"math"
	"strings"
	"sync"
	"time"

	"github.com/dengyie/apihub/common"
	kitdto "github.com/dengyie/apihub/relaykit/dto"
	"gorm.io/gorm/clause"
)

const BudgetMicrosPerUnit = 1_000_000.0

// ChannelGuardTripKind 标识渠道保护熔断或停用的触发原因类别。
type ChannelGuardTripKind string

const (
	ChannelGuardTripNone   ChannelGuardTripKind = ""
	ChannelGuardTripExpiry ChannelGuardTripKind = "expiry"
	ChannelGuardTripBudget ChannelGuardTripKind = "budget"
	ChannelGuardTripQuota  ChannelGuardTripKind = "quota"
)

// ChannelBudgetLedger 持久化记录受本地保守预算保护渠道的累计 Token 与费用账本。
// 费用统一以 10^-6 币种单位（AccumulatedCostMicros）存储，避免浮点累加误差并在重启后完整保留。
type ChannelBudgetLedger struct {
	ChannelId              int    `json:"channel_id" gorm:"primaryKey;autoIncrement:false"`
	Currency               string `json:"currency" gorm:"type:varchar(16);default:'CNY'"`
	TotalPromptTokens      int64  `json:"total_prompt_tokens" gorm:"bigint;default:0"`
	TotalCompletionTokens  int64  `json:"total_completion_tokens" gorm:"bigint;default:0"`
	TotalRequests          int64  `json:"total_requests" gorm:"bigint;default:0"`
	EstimatedFallbackCount int64  `json:"estimated_fallback_count" gorm:"bigint;default:0"`
	AccumulatedCostMicros  int64  `json:"accumulated_cost_micros" gorm:"bigint;default:0"`
	TrippedReason          string `json:"tripped_reason" gorm:"type:varchar(512);default:''"`
	TrippedAt              int64  `json:"tripped_at" gorm:"bigint;default:0"`
	UpdatedAt              int64  `json:"updated_at" gorm:"bigint;default:0"`
}

func (ChannelBudgetLedger) TableName() string {
	return "channel_budget_ledgers"
}

// ChannelBudgetRecordResult 返回单次计入账本后的累计结果与是否触发熔断。
type ChannelBudgetRecordResult struct {
	Ledger          ChannelBudgetLedger
	DeltaCostMicros int64
	Tripped         bool
	JustTripped     bool
	Reason          string
}

type channelBudgetState struct {
	mu                     sync.Mutex
	seeded                 bool
	currency               string
	totalPromptTokens      int64
	totalCompletionTokens  int64
	totalRequests          int64
	estimatedFallbackCount int64
	accumulatedCostMicros  int64
	trippedReason          string
	trippedAt              int64
	updatedAt              int64
	loggedTrip             bool
}

type ChannelGuardTripHandler func(channelID int, channelName string, kind ChannelGuardTripKind, reason string)

var (
	channelBudgetStates       sync.Map // map[int]*channelBudgetState
	channelGuardTripNotified  sync.Map // map[string]struct{} ("<channelID>:<kind>")
	channelGuardTripHandlerMu sync.RWMutex
	channelGuardTripHandler   ChannelGuardTripHandler
)

// RegisterChannelGuardTripHandler 注册当选路或巡检发现渠道已过期/超预算时的异步停用与通知回调。
func RegisterChannelGuardTripHandler(fn ChannelGuardTripHandler) {
	channelGuardTripHandlerMu.Lock()
	defer channelGuardTripHandlerMu.Unlock()
	channelGuardTripHandler = fn
}

// SetChannelQuotaNowFunc 供测试替换当前时钟并返回恢复函数。
func SetChannelQuotaNowFunc(fn func() time.Time) func() {
	prev := channelQuotaNowFunc
	if fn == nil {
		channelQuotaNowFunc = func() time.Time { return time.Now().UTC() }
	} else {
		channelQuotaNowFunc = fn
	}
	return func() {
		channelQuotaNowFunc = prev
	}
}

func notifyChannelGuardTripOnce(channelID int, channelName string, kind ChannelGuardTripKind, reason string) {
	if channelID <= 0 || kind == ChannelGuardTripNone {
		return
	}
	channelGuardTripHandlerMu.RLock()
	handler := channelGuardTripHandler
	channelGuardTripHandlerMu.RUnlock()
	if handler == nil {
		return
	}
	dedupKey := fmt.Sprintf("%d:%s", channelID, kind)
	if _, loaded := channelGuardTripNotified.LoadOrStore(dedupKey, struct{}{}); loaded {
		return
	}
	handler(channelID, channelName, kind, reason)
}

func getOrCreateChannelBudgetState(channelID int) *channelBudgetState {
	if existing, ok := channelBudgetStates.Load(channelID); ok {
		return existing.(*channelBudgetState)
	}
	created := &channelBudgetState{}
	actual, _ := channelBudgetStates.LoadOrStore(channelID, created)
	return actual.(*channelBudgetState)
}

func seedChannelBudgetStateFromDB(channelID int) (ChannelBudgetLedger, bool) {
	if DB == nil || channelID <= 0 {
		return ChannelBudgetLedger{}, true
	}
	var row ChannelBudgetLedger
	res := DB.Where("channel_id = ?", channelID).Limit(1).Find(&row)
	if res.Error != nil {
		common.SysError(fmt.Sprintf("channel #%d budget ledger seed failed: %v", channelID, res.Error))
		return ChannelBudgetLedger{}, false
	}
	if res.RowsAffected > 0 {
		return row, true
	}
	return ChannelBudgetLedger{}, true
}

func applyBudgetRowToState(state *channelBudgetState, row ChannelBudgetLedger) {
	state.currency = row.Currency
	state.totalPromptTokens = row.TotalPromptTokens
	state.totalCompletionTokens = row.TotalCompletionTokens
	state.totalRequests = row.TotalRequests
	state.estimatedFallbackCount = row.EstimatedFallbackCount
	state.accumulatedCostMicros = row.AccumulatedCostMicros
	state.trippedReason = row.TrippedReason
	state.trippedAt = row.TrippedAt
	state.updatedAt = row.UpdatedAt
	state.seeded = true
}

func budgetThresholdMicros(threshold float64) int64 {
	if threshold <= 0 || math.IsNaN(threshold) || math.IsInf(threshold, 0) {
		return 0
	}
	micros := int64(math.Floor(threshold * BudgetMicrosPerUnit))
	if micros < 1 {
		micros = 1
	}
	return micros
}

func formatCNYAmount(amount float64) string {
	if math.Abs(amount-math.Round(amount)) < 1e-6 {
		return fmt.Sprintf("%.0f 元", math.Round(amount))
	}
	return fmt.Sprintf("%.2f 元", amount)
}

func formatBudgetTrippedReason(channelName string, setting kitdto.ChannelSettings, accumulatedMicros int64) string {
	currency := setting.EffectiveBudgetCurrency()
	capTotal := setting.EffectiveBudgetCapTotal()
	accumulated := float64(accumulatedMicros) / BudgetMicrosPerUnit
	if currency == "CNY" {
		return fmt.Sprintf(
			"渠道「%s」%s预算已用尽（累计估算 %.4f 元 >= 熔断阈值 %.2f 元），已自动停用",
			channelName, formatCNYAmount(capTotal), accumulated, setting.BudgetStopThreshold,
		)
	}
	return fmt.Sprintf(
		"渠道「%s」%.2f %s 预算已用尽（累计估算 %.4f %s >= 熔断阈值 %.2f %s），已自动停用",
		channelName, capTotal, currency, accumulated, currency, setting.BudgetStopThreshold, currency,
	)
}

// CheckChannelGuard 在选路、测活及后台巡检时统一检查渠道的有效期、保守预算硬熔断与美元额度上限。
// 未配置任何风控项的渠道走无锁快路径直接返回 false。
func CheckChannelGuard(ch *Channel) (bool, string, ChannelGuardTripKind) {
	if ch == nil {
		return false, "", ChannelGuardTripNone
	}
	setting := cachedChannelSetting(ch)
	hasExpiryRaw := strings.TrimSpace(setting.ExpiresAt) != ""
	hasBudgetCap := setting.HasConservativeBudgetCap()
	hasUSDCap := setting.MaxQuotaUSD > 0 || setting.MonthlyQuotaUSD > 0
	if !hasExpiryRaw && !hasBudgetCap && !hasUSDCap {
		return false, "", ChannelGuardTripNone
	}

	if hasExpiryRaw {
		expiresAt, hasExpiry, err := setting.ParsedExpiresAt()
		if err != nil {
			reason := fmt.Sprintf("渠道「%s」有效期配置无效（%v），已拒绝调用", ch.Name, err)
			return true, reason, ChannelGuardTripExpiry
		}
		if hasExpiry && channelQuotaNowFunc().After(expiresAt) {
			reason := fmt.Sprintf("渠道「%s」已超过有效期（截止 %s），已自动停用", ch.Name, strings.TrimSpace(setting.ExpiresAt))
			if ch.Status == common.ChannelStatusEnabled {
				notifyChannelGuardTripOnce(ch.Id, ch.Name, ChannelGuardTripExpiry, reason)
			}
			return true, reason, ChannelGuardTripExpiry
		}
	}

	if hasBudgetCap {
		thresholdMicros := budgetThresholdMicros(setting.BudgetStopThreshold)
		state := getOrCreateChannelBudgetState(ch.Id)
		state.mu.Lock()
		if !state.seeded {
			if row, ok := seedChannelBudgetStateFromDB(ch.Id); ok {
				applyBudgetRowToState(state, row)
			}
		}
		accumulatedMicros := state.accumulatedCostMicros
		trippedReason := state.trippedReason
		tripped := thresholdMicros > 0 && accumulatedMicros >= thresholdMicros
		alreadyLogged := state.loggedTrip
		if tripped && !alreadyLogged {
			state.loggedTrip = true
		}
		state.mu.Unlock()

		if tripped {
			if trippedReason == "" {
				trippedReason = formatBudgetTrippedReason(ch.Name, setting, accumulatedMicros)
			}
			if !alreadyLogged {
				common.SysLog(fmt.Sprintf("channel #%d (%s) blocked by conservative budget guard: %s", ch.Id, ch.Name, trippedReason))
			}
			if ch.Status == common.ChannelStatusEnabled {
				notifyChannelGuardTripOnce(ch.Id, ch.Name, ChannelGuardTripBudget, trippedReason)
			}
			return true, trippedReason, ChannelGuardTripBudget
		}
	}

	if hasUSDCap && isChannelUSDQuotaExhausted(ch, setting) {
		return true, "channel quota limit reached", ChannelGuardTripQuota
	}

	return false, "", ChannelGuardTripNone
}

// RecordChannelConservativeBudgetUsage 按最保守单价（无缓存命中优惠）累计 Token 与估算费用，
// 原子持久化至 channel_budget_ledgers，并在达到或超过熔断阈值时立即返回 Tripped=true。
func RecordChannelConservativeBudgetUsage(
	channelID int,
	channelName string,
	setting kitdto.ChannelSettings,
	promptTokens int64,
	completionTokens int64,
	estimatedFallback bool,
) (*ChannelBudgetRecordResult, error) {
	if channelID <= 0 || !setting.HasConservativeBudgetCap() {
		return &ChannelBudgetRecordResult{}, nil
	}
	if promptTokens < 0 {
		promptTokens = 0
	}
	if completionTokens < 0 {
		completionTokens = 0
	}

	costFloatMicros := float64(promptTokens)*setting.BudgetInputPricePerMillion +
		float64(completionTokens)*setting.BudgetOutputPricePerMillion
	var deltaMicros int64
	if costFloatMicros > 0 && !math.IsNaN(costFloatMicros) && !math.IsInf(costFloatMicros, 0) {
		deltaMicros = int64(math.Ceil(costFloatMicros))
		if deltaMicros < 1 {
			deltaMicros = 1
		}
	}

	currency := setting.EffectiveBudgetCurrency()
	thresholdMicros := budgetThresholdMicros(setting.BudgetStopThreshold)
	nowUnix := channelQuotaNowFunc().Unix()

	state := getOrCreateChannelBudgetState(channelID)
	state.mu.Lock()
	defer state.mu.Unlock()

	if !state.seeded {
		if row, ok := seedChannelBudgetStateFromDB(channelID); ok {
			applyBudgetRowToState(state, row)
		}
	}

	state.currency = currency
	state.totalPromptTokens += promptTokens
	state.totalCompletionTokens += completionTokens
	state.totalRequests++
	if estimatedFallback {
		state.estimatedFallbackCount++
	}
	state.accumulatedCostMicros += deltaMicros
	state.updatedAt = nowUnix

	tripped := thresholdMicros > 0 && state.accumulatedCostMicros >= thresholdMicros
	justTripped := false
	if tripped {
		if state.trippedAt == 0 {
			state.trippedAt = nowUnix
			state.trippedReason = formatBudgetTrippedReason(channelName, setting, state.accumulatedCostMicros)
			justTripped = true
		} else if state.trippedReason == "" {
			state.trippedReason = formatBudgetTrippedReason(channelName, setting, state.accumulatedCostMicros)
		}
		state.loggedTrip = true
	}

	row := ChannelBudgetLedger{
		ChannelId:              channelID,
		Currency:               state.currency,
		TotalPromptTokens:      state.totalPromptTokens,
		TotalCompletionTokens:  state.totalCompletionTokens,
		TotalRequests:          state.totalRequests,
		EstimatedFallbackCount: state.estimatedFallbackCount,
		AccumulatedCostMicros:  state.accumulatedCostMicros,
		TrippedReason:          state.trippedReason,
		TrippedAt:              state.trippedAt,
		UpdatedAt:              state.updatedAt,
	}

	var persistErr error
	if DB != nil {
		for attempt := 0; attempt < 3; attempt++ {
			persistErr = DB.Clauses(clause.OnConflict{
				Columns:   []clause.Column{{Name: "channel_id"}},
				UpdateAll: true,
			}).Create(&row).Error
			if persistErr == nil {
				break
			}
			time.Sleep(time.Duration(attempt+1) * 15 * time.Millisecond)
		}
		if persistErr != nil {
			common.SysError(fmt.Sprintf("channel #%d failed to persist budget ledger: %v", channelID, persistErr))
		}
	}

	return &ChannelBudgetRecordResult{
		Ledger:          row,
		DeltaCostMicros: deltaMicros,
		Tripped:         tripped,
		JustTripped:     justTripped,
		Reason:          state.trippedReason,
	}, persistErr
}

// GetChannelBudgetLedger 读取指定渠道最新的持久化账本快照。
func GetChannelBudgetLedger(channelID int) (*ChannelBudgetLedger, error) {
	if channelID <= 0 {
		return nil, fmt.Errorf("invalid channel id: %d", channelID)
	}
	state := getOrCreateChannelBudgetState(channelID)
	state.mu.Lock()
	defer state.mu.Unlock()

	if !state.seeded {
		row, ok := seedChannelBudgetStateFromDB(channelID)
		if !ok {
			return nil, fmt.Errorf("failed to query budget ledger for channel #%d", channelID)
		}
		applyBudgetRowToState(state, row)
	}

	snapshot := ChannelBudgetLedger{
		ChannelId:              channelID,
		Currency:               state.currency,
		TotalPromptTokens:      state.totalPromptTokens,
		TotalCompletionTokens:  state.totalCompletionTokens,
		TotalRequests:          state.totalRequests,
		EstimatedFallbackCount: state.estimatedFallbackCount,
		AccumulatedCostMicros:  state.accumulatedCostMicros,
		TrippedReason:          state.trippedReason,
		TrippedAt:              state.trippedAt,
		UpdatedAt:              state.updatedAt,
	}
	return &snapshot, nil
}

// ListActiveGuardedChannels 返回所有启用中且配置了有效期或保守预算上限的渠道。
func ListActiveGuardedChannels() ([]*Channel, error) {
	if DB == nil {
		return nil, nil
	}
	var channels []*Channel
	err := DB.Where(
		"status = ? AND setting IS NOT NULL AND setting != '' AND (setting LIKE ? OR setting LIKE ?)",
		common.ChannelStatusEnabled,
		"%expires_at%",
		"%budget_stop_threshold%",
	).Omit("key").Find(&channels).Error
	if err != nil {
		return nil, err
	}
	return channels, nil
}

// InvalidateChannelBudgetLedgerState 在渠道配置或状态变更时清理内存账本快照与通知去重标记。
func InvalidateChannelBudgetLedgerState(channelID int) {
	if channelID <= 0 {
		return
	}
	channelBudgetStates.Delete(channelID)
	channelGuardTripNotified.Delete(fmt.Sprintf("%d:%s", channelID, ChannelGuardTripExpiry))
	channelGuardTripNotified.Delete(fmt.Sprintf("%d:%s", channelID, ChannelGuardTripBudget))
}

// ResetAllChannelBudgetLedgerStates 清空全部渠道预算账本内存缓存与通知回调去重状态（供测试隔离使用）。
func ResetAllChannelBudgetLedgerStates() {
	channelBudgetStates.Range(func(key, _ any) bool {
		channelBudgetStates.Delete(key)
		return true
	})
	channelGuardTripNotified.Range(func(key, _ any) bool {
		channelGuardTripNotified.Delete(key)
		return true
	})
}
