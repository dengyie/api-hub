package model

import (
	"fmt"
	"math"
	"strings"
	"sync"
	"time"

	"github.com/dengyie/apihub/common"
	kitdto "github.com/dengyie/apihub/relaykit/dto"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

const BudgetMicrosPerUnit = 1_000_000.0

// ChannelGuardTripKind 标识渠道保护熔断或停用的触发原因类别。
type ChannelGuardTripKind string

const (
	ChannelGuardTripNone        ChannelGuardTripKind = ""
	ChannelGuardTripExpiry      ChannelGuardTripKind = "expiry"
	ChannelGuardTripBudget      ChannelGuardTripKind = "budget"
	ChannelGuardTripQuota       ChannelGuardTripKind = "quota"
	ChannelGuardTripLedgerError ChannelGuardTripKind = "ledger_error"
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
	UpdatedAt              int64  `json:"updated_at" gorm:"bigint;default:0;autoUpdateTime:false"`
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

func resetBudgetStateLocked(state *channelBudgetState) {
	state.seeded = false
	state.currency = ""
	state.totalPromptTokens = 0
	state.totalCompletionTokens = 0
	state.totalRequests = 0
	state.estimatedFallbackCount = 0
	state.accumulatedCostMicros = 0
	state.trippedReason = ""
	state.trippedAt = 0
	state.updatedAt = 0
	state.loggedTrip = false
}

func budgetLedgerSnapshotFromState(channelID int, state *channelBudgetState) ChannelBudgetLedger {
	return ChannelBudgetLedger{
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
}

func applyBudgetDeltaToStateLocked(
	state *channelBudgetState,
	channelName string,
	setting kitdto.ChannelSettings,
	currency string,
	promptTokens int64,
	completionTokens int64,
	fallbackDelta int64,
	deltaMicros int64,
	thresholdMicros int64,
	nowUnix int64,
) (tripped bool, justTripped bool) {
	state.currency = currency
	state.totalPromptTokens += promptTokens
	state.totalCompletionTokens += completionTokens
	state.totalRequests++
	state.estimatedFallbackCount += fallbackDelta
	prevAccumulated := state.accumulatedCostMicros
	state.accumulatedCostMicros += deltaMicros
	state.updatedAt = nowUnix
	state.seeded = true

	wasTripped := thresholdMicros > 0 && prevAccumulated >= thresholdMicros
	tripped = thresholdMicros > 0 && state.accumulatedCostMicros >= thresholdMicros
	if tripped {
		if !wasTripped || state.trippedAt == 0 {
			state.trippedAt = nowUnix
			state.trippedReason = formatBudgetTrippedReason(channelName, setting, state.accumulatedCostMicros)
			justTripped = true
		} else if state.trippedReason == "" {
			state.trippedReason = formatBudgetTrippedReason(channelName, setting, state.accumulatedCostMicros)
		}
		state.loggedTrip = true
	} else if state.trippedAt != 0 || state.trippedReason != "" || state.loggedTrip {
		state.trippedAt = 0
		state.trippedReason = ""
		state.loggedTrip = false
	}
	return tripped, justTripped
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
		seedOK := true
		if !state.seeded {
			if row, ok := seedChannelBudgetStateFromDB(ch.Id); ok {
				applyBudgetRowToState(state, row)
			} else {
				seedOK = false
			}
		}
		accumulatedMicros := state.accumulatedCostMicros
		trippedReason := state.trippedReason
		tripped := seedOK && thresholdMicros > 0 && accumulatedMicros >= thresholdMicros
		alreadyLogged := state.loggedTrip
		if tripped && !alreadyLogged {
			state.loggedTrip = true
		} else if seedOK && !tripped {
			state.loggedTrip = false
		}
		state.mu.Unlock()

		if !seedOK {
			reason := fmt.Sprintf("渠道「%s」预算账本读取失败，已临时拦截调用以防超支", ch.Name)
			return true, reason, ChannelGuardTripLedgerError
		}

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
	var fallbackDelta int64
	if estimatedFallback {
		fallbackDelta = 1
	}

	state := getOrCreateChannelBudgetState(channelID)
	state.mu.Lock()
	defer state.mu.Unlock()

	if DB == nil {
		tripped, justTripped := applyBudgetDeltaToStateLocked(
			state, channelName, setting, currency,
			promptTokens, completionTokens, fallbackDelta, deltaMicros, thresholdMicros, nowUnix,
		)
		row := budgetLedgerSnapshotFromState(channelID, state)
		return &ChannelBudgetRecordResult{
			Ledger:          row,
			DeltaCostMicros: deltaMicros,
			Tripped:         tripped,
			JustTripped:     justTripped,
			Reason:          state.trippedReason,
		}, nil
	}

	var persisted ChannelBudgetLedger
	var txTripped bool
	var txJustTripped bool
	var persistErr error
	for attempt := 0; attempt < 3; attempt++ {
		txTripped = false
		txJustTripped = false
		persistErr = DB.Transaction(func(tx *gorm.DB) error {
			initRow := ChannelBudgetLedger{
				ChannelId: channelID,
				Currency:  currency,
				UpdatedAt: nowUnix,
			}
			if err := tx.Clauses(clause.OnConflict{
				Columns:   []clause.Column{{Name: "channel_id"}},
				DoNothing: true,
			}).Create(&initRow).Error; err != nil {
				return err
			}
			if err := tx.Model(&ChannelBudgetLedger{}).
				Where("channel_id = ?", channelID).
				Updates(map[string]any{
					"currency":                 currency,
					"total_prompt_tokens":      gorm.Expr("total_prompt_tokens + ?", promptTokens),
					"total_completion_tokens":  gorm.Expr("total_completion_tokens + ?", completionTokens),
					"total_requests":           gorm.Expr("total_requests + 1"),
					"estimated_fallback_count": gorm.Expr("estimated_fallback_count + ?", fallbackDelta),
					"accumulated_cost_micros":  gorm.Expr("accumulated_cost_micros + ?", deltaMicros),
					"updated_at":               nowUnix,
				}).Error; err != nil {
				return err
			}
			var current ChannelBudgetLedger
			if err := tx.Where("channel_id = ?", channelID).First(&current).Error; err != nil {
				return err
			}

			prevAccumulated := current.AccumulatedCostMicros - deltaMicros
			wasTripped := thresholdMicros > 0 && prevAccumulated >= thresholdMicros
			txTripped = thresholdMicros > 0 && current.AccumulatedCostMicros >= thresholdMicros
			if txTripped {
				if !wasTripped || current.TrippedAt == 0 {
					current.TrippedAt = nowUnix
					current.TrippedReason = formatBudgetTrippedReason(channelName, setting, current.AccumulatedCostMicros)
					txJustTripped = true
					if err := tx.Model(&ChannelBudgetLedger{}).Where("channel_id = ?", channelID).Updates(map[string]any{
						"tripped_at":     current.TrippedAt,
						"tripped_reason": current.TrippedReason,
					}).Error; err != nil {
						return err
					}
				} else if current.TrippedReason == "" {
					current.TrippedReason = formatBudgetTrippedReason(channelName, setting, current.AccumulatedCostMicros)
					if err := tx.Model(&ChannelBudgetLedger{}).Where("channel_id = ?", channelID).Updates(map[string]any{
						"tripped_reason": current.TrippedReason,
					}).Error; err != nil {
						return err
					}
				}
			} else if current.TrippedAt != 0 || current.TrippedReason != "" {
				current.TrippedAt = 0
				current.TrippedReason = ""
				if err := tx.Model(&ChannelBudgetLedger{}).Where("channel_id = ?", channelID).Updates(map[string]any{
					"tripped_at":     0,
					"tripped_reason": "",
				}).Error; err != nil {
					return err
				}
			}

			persisted = current
			return nil
		})
		if persistErr == nil {
			break
		}
		time.Sleep(time.Duration(attempt+1) * 15 * time.Millisecond)
	}

	if persistErr != nil {
		common.SysError(fmt.Sprintf("channel #%d failed to persist budget ledger: %v", channelID, persistErr))
		if state.seeded {
			tripped, justTripped := applyBudgetDeltaToStateLocked(
				state, channelName, setting, currency,
				promptTokens, completionTokens, fallbackDelta, deltaMicros, thresholdMicros, nowUnix,
			)
			row := budgetLedgerSnapshotFromState(channelID, state)
			return &ChannelBudgetRecordResult{
				Ledger:          row,
				DeltaCostMicros: deltaMicros,
				Tripped:         tripped,
				JustTripped:     justTripped,
				Reason:          state.trippedReason,
			}, persistErr
		}
		tripped := thresholdMicros > 0 && deltaMicros >= thresholdMicros
		var reason string
		var trippedAt int64
		if tripped {
			trippedAt = nowUnix
			reason = formatBudgetTrippedReason(channelName, setting, deltaMicros)
		}
		return &ChannelBudgetRecordResult{
			Ledger: ChannelBudgetLedger{
				ChannelId:              channelID,
				Currency:               currency,
				TotalPromptTokens:      promptTokens,
				TotalCompletionTokens:  completionTokens,
				TotalRequests:          1,
				EstimatedFallbackCount: fallbackDelta,
				AccumulatedCostMicros:  deltaMicros,
				TrippedReason:          reason,
				TrippedAt:              trippedAt,
				UpdatedAt:              nowUnix,
			},
			DeltaCostMicros: deltaMicros,
			Tripped:         tripped,
			JustTripped:     tripped,
			Reason:          reason,
		}, persistErr
	}

	applyBudgetRowToState(state, persisted)
	state.loggedTrip = txTripped

	return &ChannelBudgetRecordResult{
		Ledger:          persisted,
		DeltaCostMicros: deltaMicros,
		Tripped:         txTripped,
		JustTripped:     txJustTripped,
		Reason:          persisted.TrippedReason,
	}, nil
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

// InvalidateChannelBudgetLedgerState 在渠道配置或状态变更时重置内存账本快照与通知去重标记。
// 在状态互斥锁内重置字段而非删除 map 项，确保并发写账本与失效不会分裂为两把锁。
func InvalidateChannelBudgetLedgerState(channelID int) {
	if channelID <= 0 {
		return
	}
	if existing, ok := channelBudgetStates.Load(channelID); ok {
		state := existing.(*channelBudgetState)
		state.mu.Lock()
		resetBudgetStateLocked(state)
		state.mu.Unlock()
	}
	channelGuardTripNotified.Delete(fmt.Sprintf("%d:%s", channelID, ChannelGuardTripExpiry))
	channelGuardTripNotified.Delete(fmt.Sprintf("%d:%s", channelID, ChannelGuardTripBudget))
}

func deleteChannelBudgetLedgerForChannel(channelID int) error {
	if channelID <= 0 {
		return nil
	}
	state := getOrCreateChannelBudgetState(channelID)
	state.mu.Lock()
	defer state.mu.Unlock()

	var err error
	if DB != nil {
		err = DB.Where("channel_id = ?", channelID).Delete(&ChannelBudgetLedger{}).Error
		if err != nil && isMissingTableError(err) {
			err = nil
		}
	}
	resetBudgetStateLocked(state)
	channelGuardTripNotified.Delete(fmt.Sprintf("%d:%s", channelID, ChannelGuardTripExpiry))
	channelGuardTripNotified.Delete(fmt.Sprintf("%d:%s", channelID, ChannelGuardTripBudget))
	return err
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
