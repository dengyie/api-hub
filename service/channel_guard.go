package service

import (
	"context"
	"fmt"
	"math"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/bytedance/gopkg/util/gopool"
	"github.com/dengyie/apihub/common"
	"github.com/dengyie/apihub/constant"
	"github.com/dengyie/apihub/logger"
	"github.com/dengyie/apihub/model"
	relaycommon "github.com/dengyie/apihub/relay/common"
	"github.com/dengyie/apihub/relaykit/dto"
	"github.com/gin-gonic/gin"
)

const (
	channelGuardSweepInterval        = 1 * time.Minute
	channelGuardFallbackFactor       = 1.25
	channelGuardNotifyTypePrefix     = "channel_guard"
)

var (
	channelGuardInitOnce     sync.Once
	channelGuardSweepOnce    sync.Once
	channelGuardSweepRunning atomic.Bool
)

// InitChannelGuard 注册渠道风控（到期/保守预算）的异步自动停用与管理员通知钩子。
func InitChannelGuard() {
	channelGuardInitOnce.Do(func() {
		model.RegisterChannelGuardTripHandler(func(channelID int, channelName string, kind model.ChannelGuardTripKind, reason string) {
			gopool.Go(func() {
				DisableChannelForGuard(channelID, channelName, kind, reason)
			})
		})
	})
}

func formatChannelGuardNotifyType(channelID int, kind model.ChannelGuardTripKind) string {
	return fmt.Sprintf("%s_%s_%d", channelGuardNotifyTypePrefix, string(kind), channelID)
}

// DisableChannelForGuard 因到期或保守预算熔断永久停用指定渠道（手动禁用态，不被被动复活捞回），
// 关闭其活动 WebSocket 并异步通知管理员，选路层随之降级至同模型其余可用渠道。
func DisableChannelForGuard(channelID int, channelName string, kind model.ChannelGuardTripKind, reason string) {
	if channelID <= 0 {
		return
	}
	if model.DB == nil {
		return
	}
	success := model.UpdateChannelStatus(channelID, "", common.ChannelStatusManuallyDisabled, reason)
	if !success {
		return
	}

	CloseActiveWebSocketsForChannel(channelID, ChannelDisabledCloseReason)

	var subject string
	switch kind {
	case model.ChannelGuardTripExpiry:
		subject = fmt.Sprintf("通道「%s」（#%d）已到期自动停用", channelName, channelID)
	case model.ChannelGuardTripBudget:
		subject = fmt.Sprintf("通道「%s」（#%d）预算熔断已自动停用", channelName, channelID)
	default:
		subject = fmt.Sprintf("通道「%s」（#%d）风控已自动停用", channelName, channelID)
	}
	content := fmt.Sprintf("%s\n\n已停止向该渠道发送任何新请求，并自动切换回其余可用默认渠道。", reason)
	common.SysLog(fmt.Sprintf("channel guard auto-disabled #%d (%s) [%s]: %s", channelID, channelName, kind, reason))

	if !model.DB.Migrator().HasTable(&model.User{}) {
		return
	}
	root := model.GetRootUser()
	if root == nil || root.Id <= 0 {
		return
	}
	baseUser := root.ToBaseUser()
	gopool.Go(func() {
		if err := NotifyUser(baseUser.Id, baseUser.Email, baseUser.GetSetting(), dto.NewNotify(formatChannelGuardNotifyType(channelID, kind), subject, content, nil)); err != nil {
			common.SysLog(fmt.Sprintf("failed to notify root user for channel guard #%d: %s", channelID, err.Error()))
		}
	})
}

func conservativeTokensForChannelBudget(
	ctx *gin.Context,
	relayInfo *relaycommon.RelayInfo,
	usage *dto.Usage,
	summary textQuotaSummary,
) (promptTokens int64, completionTokens int64, estimatedFallback bool) {
	normalizedUsage := effectiveBillingUsage(usage)
	localEstimated := normalizedUsage == nil ||
		(ctx != nil && common.GetContextKeyBool(ctx, constant.ContextKeyLocalCountTokens)) ||
		(usage != nil && usage.BillingUsage != nil && usage.BillingUsage.Estimated) ||
		(normalizedUsage.BillingUsage != nil && normalizedUsage.BillingUsage.Estimated) ||
		(normalizedUsage.PromptTokens == 0 && normalizedUsage.CompletionTokens == 0)

	if localEstimated {
		basePrompt := summary.PromptTokens
		if normalizedUsage != nil && normalizedUsage.PromptTokens > basePrompt {
			basePrompt = normalizedUsage.PromptTokens
		}
		if relayInfo != nil && relayInfo.GetEstimatePromptTokens() > basePrompt {
			basePrompt = relayInfo.GetEstimatePromptTokens()
		}
		if basePrompt <= 0 {
			basePrompt = 1
		}
		baseComp := max(summary.CompletionTokens, 0)
		if normalizedUsage != nil && normalizedUsage.CompletionTokens > baseComp {
			baseComp = normalizedUsage.CompletionTokens
		}
		promptTokens = int64(math.Ceil(float64(basePrompt) * channelGuardFallbackFactor))
		completionTokens = int64(math.Ceil(float64(baseComp) * channelGuardFallbackFactor))
		return promptTokens, completionTokens, true
	}

	// 保守计量：严禁应用任何缓存命中折扣；所有输入 Token（含缓存读/写）全额按无缓存高峰单价累计。
	if summary.IsClaudeUsageSemantic {
		promptTokens = int64(normalizedUsage.PromptTokens + normalizedUsage.PromptTokensDetails.CachedTokens + normalizedUsage.PromptTokensDetails.CacheCreationTokensTotal())
	} else {
		cachedAndCreation := normalizedUsage.PromptTokensDetails.CachedTokens + normalizedUsage.PromptTokensDetails.CacheCreationTokensTotal()
		promptTokens = int64(max(normalizedUsage.PromptTokens, cachedAndCreation))
	}
	completionTokens = int64(max(normalizedUsage.CompletionTokens, normalizedUsage.CompletionTokenDetails.ReasoningTokens))
	if promptTokens < 0 {
		promptTokens = 0
	}
	if completionTokens < 0 {
		completionTokens = 0
	}
	return promptTokens, completionTokens, false
}

// RecordChannelBudgetForUsage 为不走 PostTextConsumeQuota 的调用路径（如渠道测活）提供统一的保守预算记账入口。
func RecordChannelBudgetForUsage(ctx *gin.Context, relayInfo *relaycommon.RelayInfo, usage *dto.Usage) {
	if relayInfo == nil || relayInfo.ChannelId <= 0 || !relayInfo.ChannelSetting.HasConservativeBudgetCap() {
		return
	}
	billingUsage := effectiveBillingUsage(usage)
	summary := textQuotaSummary{
		UsageSemantic: usageSemanticFromUsage(relayInfo, billingUsage),
	}
	summary.IsClaudeUsageSemantic = summary.UsageSemantic == "anthropic"
	if billingUsage != nil {
		summary.PromptTokens = billingUsage.PromptTokens
		summary.CompletionTokens = billingUsage.CompletionTokens
		summary.TotalTokens = billingUsage.PromptTokens + billingUsage.CompletionTokens
		summary.CacheTokens = billingUsage.PromptTokensDetails.CachedTokens
		summary.CacheCreationTokens = billingUsage.PromptTokensDetails.CacheCreationTokensTotal()
	} else {
		summary.PromptTokens = relayInfo.GetEstimatePromptTokens()
		summary.TotalTokens = summary.PromptTokens
	}
	RecordChannelBudgetAfterConsume(ctx, relayInfo, billingUsage, summary)
}

// RecordChannelBudgetAfterConsume 在每次文本请求结算后，针对配置了保守预算熔断的渠道累加费用并持久化账本；
// 若达到或超过熔断阈值，立即同步执行停用保护。
func RecordChannelBudgetAfterConsume(ctx *gin.Context, relayInfo *relaycommon.RelayInfo, usage *dto.Usage, summary textQuotaSummary) {
	if relayInfo == nil || relayInfo.ChannelId <= 0 || !relayInfo.ChannelSetting.HasConservativeBudgetCap() {
		return
	}

	promptTokens, completionTokens, estimatedFallback := conservativeTokensForChannelBudget(ctx, relayInfo, usage, summary)
	res, err := model.RecordChannelConservativeBudgetUsage(
		relayInfo.ChannelId,
		relayInfo.ChannelName,
		relayInfo.ChannelSetting,
		promptTokens,
		completionTokens,
		estimatedFallback,
	)
	if err != nil {
		logger.LogError(ctx, fmt.Sprintf("channel #%d conservative budget ledger persist failed: %v", relayInfo.ChannelId, err))
	}
	if res != nil && res.Tripped {
		DisableChannelForGuard(relayInfo.ChannelId, relayInfo.ChannelName, model.ChannelGuardTripBudget, res.Reason)
	}
}

// StartChannelGuardSweepTask 启动后台到期/预算守卫定时巡检任务，即使长期无请求也能准时停用过期渠道。
func StartChannelGuardSweepTask() {
	channelGuardSweepOnce.Do(func() {
		if !common.IsMasterNode {
			return
		}
		gopool.Go(func() {
			logger.LogInfo(context.Background(), fmt.Sprintf("channel guard sweep task started: tick=%s", channelGuardSweepInterval))
			ticker := time.NewTicker(channelGuardSweepInterval)
			defer ticker.Stop()

			RunChannelGuardSweepOnce()
			for range ticker.C {
				RunChannelGuardSweepOnce()
			}
		})
	})
}

// RunChannelGuardSweepOnce 执行一轮活跃受保护渠道的到期与预算状态巡检。
func RunChannelGuardSweepOnce() {
	if !channelGuardSweepRunning.CompareAndSwap(false, true) {
		return
	}
	defer channelGuardSweepRunning.Store(false)

	channels, err := model.ListActiveGuardedChannels()
	if err != nil {
		logger.LogWarn(context.Background(), fmt.Sprintf("channel guard sweep query failed: %v", err))
		return
	}
	for _, ch := range channels {
		if ch == nil {
			continue
		}
		blocked, reason, kind := model.CheckChannelGuard(ch)
		if blocked && (kind == model.ChannelGuardTripExpiry || kind == model.ChannelGuardTripBudget) {
			if strings.TrimSpace(reason) == "" {
				reason = "channel guard triggered"
			}
			DisableChannelForGuard(ch.Id, ch.Name, kind, reason)
		}
	}
}
