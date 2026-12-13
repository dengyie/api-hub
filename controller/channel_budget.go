package controller

import (
	"math"
	"net/http"
	"strconv"

	"github.com/dengyie/apihub/common"
	"github.com/dengyie/apihub/model"
	"github.com/gin-gonic/gin"
)

type channelBudgetStatusResponse struct {
	ChannelID                   int     `json:"channel_id"`
	ChannelName                 string  `json:"channel_name"`
	Status                      int     `json:"status"`
	ExpiresAt                   string  `json:"expires_at,omitempty"`
	Expired                     bool    `json:"expired"`
	Currency                    string  `json:"currency"`
	BudgetCapTotal              float64 `json:"budget_cap_total"`
	BudgetStopThreshold         float64 `json:"budget_stop_threshold"`
	BudgetInputPricePerMillion  float64 `json:"budget_input_price_per_million"`
	BudgetOutputPricePerMillion float64 `json:"budget_output_price_per_million"`
	TotalPromptTokens           int64   `json:"total_prompt_tokens"`
	TotalCompletionTokens       int64   `json:"total_completion_tokens"`
	TotalRequests               int64   `json:"total_requests"`
	EstimatedFallbackCount      int64   `json:"estimated_fallback_count"`
	AccumulatedCostMicros       int64   `json:"accumulated_cost_micros"`
	AccumulatedCost             float64 `json:"accumulated_cost"`
	RemainingUntilStop          float64 `json:"remaining_until_stop"`
	RemainingTotalBudget        float64 `json:"remaining_total_budget"`
	Tripped                     bool    `json:"tripped"`
	TrippedReason               string  `json:"tripped_reason,omitempty"`
	TrippedAt                   int64   `json:"tripped_at"`
	UpdatedAt                   int64   `json:"updated_at"`
}

// GetChannelBudgetStatus 返回指定渠道的持久化本地保守预算账本与有效期保护状态。
func GetChannelBudgetStatus(c *gin.Context) {
	c.Header("Cache-Control", "no-store")
	id, err := strconv.Atoi(c.Param("id"))
	if err != nil || id <= 0 {
		c.JSON(http.StatusBadRequest, gin.H{"success": false, "message": "Invalid channel id"})
		return
	}

	channel, err := model.GetChannelById(id, true)
	if err != nil || channel == nil {
		c.JSON(http.StatusNotFound, gin.H{"success": false, "message": "Channel not found"})
		return
	}

	ledger, err := model.GetChannelBudgetLedger(channel.Id)
	if err != nil {
		common.ApiError(c, err)
		return
	}

	setting := channel.GetSetting()
	blocked, blockReason, blockKind := model.CheckChannelGuard(channel)
	accumulatedCost := float64(ledger.AccumulatedCostMicros) / model.BudgetMicrosPerUnit
	capTotal := setting.EffectiveBudgetCapTotal()

	remainingUntilStop := 0.0
	if setting.BudgetStopThreshold > 0 {
		remainingUntilStop = math.Max(0, setting.BudgetStopThreshold-accumulatedCost)
	}
	remainingTotal := 0.0
	if capTotal > 0 {
		remainingTotal = math.Max(0, capTotal-accumulatedCost)
	}

	trippedReason := ""
	trippedAt := int64(0)
	if blocked {
		trippedReason = blockReason
		if blockKind == model.ChannelGuardTripBudget {
			trippedAt = ledger.TrippedAt
			if ledger.TrippedReason != "" {
				trippedReason = ledger.TrippedReason
			}
		}
	}

	resp := channelBudgetStatusResponse{
		ChannelID:                   channel.Id,
		ChannelName:                 channel.Name,
		Status:                      channel.Status,
		ExpiresAt:                   setting.ExpiresAt,
		Expired:                     blocked && blockKind == model.ChannelGuardTripExpiry,
		Currency:                    setting.EffectiveBudgetCurrency(),
		BudgetCapTotal:              capTotal,
		BudgetStopThreshold:         setting.BudgetStopThreshold,
		BudgetInputPricePerMillion:  setting.BudgetInputPricePerMillion,
		BudgetOutputPricePerMillion: setting.BudgetOutputPricePerMillion,
		TotalPromptTokens:           ledger.TotalPromptTokens,
		TotalCompletionTokens:       ledger.TotalCompletionTokens,
		TotalRequests:               ledger.TotalRequests,
		EstimatedFallbackCount:      ledger.EstimatedFallbackCount,
		AccumulatedCostMicros:       ledger.AccumulatedCostMicros,
		AccumulatedCost:             accumulatedCost,
		RemainingUntilStop:          remainingUntilStop,
		RemainingTotalBudget:        remainingTotal,
		Tripped:                     blocked,
		TrippedReason:               trippedReason,
		TrippedAt:                   trippedAt,
		UpdatedAt:                   ledger.UpdatedAt,
	}
	common.ApiSuccess(c, resp)
}
