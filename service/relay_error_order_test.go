package service

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/dengyie/apihub/loadbalancer"
	"github.com/dengyie/apihub/relaykit/types"
	"github.com/dengyie/apihub/setting/operation_setting"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// 这组用例钉的是 DecideRelayRetry 的**判定顺序**，而不是分类器本身。
//
// 分类器早就认得这些报文（#274 的 hydration 原话一直在 IsReasoningHydrationError
// 的判据里），但分支被放在了 alwaysSkipCodes / 状态码区间两道闸门之后，于是
// 永远走不到——生产上表现为「分类对了，行为没变」。
//
// 顺序敏感的成因值得写在测试里：上游绝大多数 400/502 都被包装成
// ErrorCodeBadResponseBody，而该错误码默认就在 alwaysSkipCodes 里，闸门直接
// stop；即便不在，默认 retryRanges 也明确排除 400。任何「本该重试」的新判据
// 只要放在闸门之后，就只能靠改配置生效，而线上没人会去改。
func newRetryDecisionContext(t *testing.T) *gin.Context {
	t.Helper()
	gin.SetMode(gin.TestMode)
	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	c.Request = httptest.NewRequest(http.MethodPost, "/v1/responses", nil)
	return c
}

func TestDecideRelayRetryHydrationBeforeAlwaysSkipGates(t *testing.T) {
	c := newRetryDecisionContext(t)
	err := types.NewErrorWithStatusCode(
		errors.New("The encrypted content for item rs_07f1 could not be verified. Reason: reasoning hydration failed: Encrypted content could not be decrypted or parsed."),
		types.ErrorCodeBadResponseBody,
		http.StatusBadRequest,
	)
	require.True(t, operation_setting.IsAlwaysSkipRetryCode(err.GetErrorCode()),
		"前置条件：bad_response_body 默认在 alwaysSkipCodes 里 —— 这正是旧分支成为死代码的原因")

	decision := DecideRelayRetry(c, err, 3)
	assert.Equal(t, "retry", decision.Action, "水合失败必须换渠道重试")
	assert.Equal(t, "reasoning_hydration_failed", decision.Reason)
}

func TestDecideRelayRetryCodexIdentityConflictBeforeAlwaysSkipGates(t *testing.T) {
	c := newRetryDecisionContext(t)
	err := types.NewErrorWithStatusCode(
		errors.New("codex_session_identity_conflict: 会话标识、来源或请求类型字段存在冲突"),
		types.ErrorCodeBadResponseBody,
		http.StatusBadRequest,
	)
	require.True(t, operation_setting.IsAlwaysSkipRetryCode(err.GetErrorCode()))

	decision := DecideRelayRetry(c, err, 3)
	assert.Equal(t, "retry", decision.Action, "会话身份冲突换渠道/重连即自愈，不能停在 400")
	assert.Equal(t, "codex_validation_error", decision.Reason)
}

func TestDecideRelayRetryResponsesAPINotSupportedBeforeAlwaysSkipGates(t *testing.T) {
	c := newRetryDecisionContext(t)
	// #368 生产原文。上游把 400 包进了 bad_response_status_code，
	// 旧路径会落到「400 不在 retryRanges」的 status_not_retryable。
	err := types.NewErrorWithStatusCode(
		errors.New("api_not_supported: Responses API does not supported, for Codex users: Downgrade to 0.80.0."),
		types.ErrorCodeBadResponseStatusCode,
		http.StatusBadRequest,
	)

	decision := DecideRelayRetry(c, err, 3)
	assert.Equal(t, "retry", decision.Action)
	assert.Equal(t, "responses_api_not_supported", decision.Reason)
}

// TestClassifyBreakerEffectMatchesRetryClassification 保证「重试」与「熔断」
// 两侧对同一报文给出**同一个成因**。两侧分叉时最典型的症状是：请求被换渠道
// 重试了，但故障渠道没被冷却，下一个请求继续撞；或者反过来，一个参数问题把
// 整条渠道熔了。
func TestClassifyBreakerEffectMatchesRetryClassification(t *testing.T) {
	cases := []struct {
		name      string
		message   string
		code      types.ErrorCode
		status    int
		want      BreakerEffectType
		wantRetry string
	}{
		{
			name:      "responses api not supported (#368)",
			message:   "api_not_supported: Responses API does not supported, for Codex users: Downgrade to 0.80.0.",
			code:      types.ErrorCodeBadResponseStatusCode,
			status:    http.StatusBadRequest,
			want:      BreakerResponsesAPINotSupported,
			wantRetry: "retry",
		},
		{
			name:      "concurrency full (#377)",
			message:   "当前并发已满（2/2），请稍后重试",
			code:      types.ErrorCodeBadResponseStatusCode,
			status:    http.StatusServiceUnavailable,
			want:      BreakerRateLimit,
			wantRetry: "retry",
		},
		{
			name:      "hydration failure (#274)",
			message:   "This item was created under a different OpenAI resource. Please use the same resource that created the item to access it.",
			code:      types.ErrorCodeBadResponseBody,
			status:    http.StatusBadRequest,
			want:      BreakerNone,
			wantRetry: "retry",
		},
		{
			name:      "self-healing daily quota (#394)",
			message:   "The shared daily limit for the free models is exhausted. It resets at 00:00 Moscow time.",
			code:      types.ErrorCodeBadResponseStatusCode,
			status:    http.StatusTooManyRequests,
			want:      BreakerRateLimit,
			wantRetry: "retry",
		},
		{
			// 哨兵拦截（2026-11-18 kunyou 免费池生产形态）：专属错误码保证
			// BreakerSentinel（no-op）而非 BreakerRelay/None 分叉，且换渠道重试。
			name:      "upstream anti-probe sentinel (kunyou)",
			message:   "上游反滥用哨兵拦截: 当前网络的请求存在异常，已被临时限制访问，请稍后再试。",
			code:      types.ErrorCodeUpstreamSentinelBlocked,
			status:    http.StatusBadGateway,
			want:      BreakerSentinel,
			wantRetry: "retry",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := types.NewErrorWithStatusCode(errors.New(tc.message), tc.code, tc.status)
			effect, _ := ClassifyBreakerEffect(err)
			assert.Equal(t, tc.want, effect)

			c := newRetryDecisionContext(t)
			assert.Equal(t, tc.wantRetry, DecideRelayRetry(c, err, 3).Action)
		})
	}
}

func TestDecideRelayRetryModelUnavailableAndSessionTurnBeforeAlwaysSkipGates(t *testing.T) {
	c := newRetryDecisionContext(t)

	planMissing := types.NewErrorWithStatusCode(
		errors.New("Model hy4-flash-free isn't included in OpenCode Go."),
		types.ErrorCodeBadResponseBody,
		http.StatusBadRequest,
	)
	require.True(t, operation_setting.IsAlwaysSkipRetryCode(planMissing.GetErrorCode()))
	decision := DecideRelayRetry(c, planMissing, 3)
	assert.Equal(t, "retry", decision.Action)
	assert.Equal(t, "model_unavailable_retry", decision.Reason)

	thinkingHist := types.NewErrorWithStatusCode(
		errors.New("The `reasoning_content` in the thinking mode must be passed back to the API."),
		types.ErrorCodeBadResponseBody,
		http.StatusBadRequest,
	)
	decision = DecideRelayRetry(c, thinkingHist, 3)
	assert.Equal(t, "retry", decision.Action)
	assert.Equal(t, "thinking_history_incompatible", decision.Reason)

	turnLimit := types.WithOpenAIError(types.OpenAIError{
		Code:    "session_turn_limit_exceeded",
		Message: "当前会话模型已回复 100 轮，达到上限。This conversation has reached 100 model turns.",
	}, http.StatusBadRequest)
	decision = DecideRelayRetry(c, turnLimit, 3)
	assert.Equal(t, "retry", decision.Action)
	assert.Equal(t, "session_turn_limit_exceeded", decision.Reason)
}

func TestStreamBrokenCarryingQuotaOrPlanExclusionPrecedence(t *testing.T) {
	c := newRetryDecisionContext(t)

	sseQuota := types.NewErrorWithStatusCode(&loadbalancer.StreamBrokenError{
		ChannelID: 385,
		Reason:    "upstream_error_frame",
		Err:       errors.New(`{"error":{"message":"ZCode: Your Start Plan balance is insufficient. Switch to another model or subscribe to a Coding Plan to continue. (429: you can retry your request)","type":"api_error"}}`),
	}, types.ErrorCodeBadResponseBody, http.StatusBadGateway)
	effect, _ := ClassifyBreakerEffect(sseQuota)
	assert.Equal(t, BreakerQuota, effect)
	decision := DecideRelayRetry(c, sseQuota, 3)
	assert.Equal(t, "retry", decision.Action)
	assert.Equal(t, "upstream_quota_exhausted", decision.Reason)

	ssePlanExcluded := types.NewErrorWithStatusCode(&loadbalancer.StreamBrokenError{
		ChannelID: 385,
		Reason:    "upstream_error_frame",
		Err:       errors.New(`{"error":{"message":"ZCode: ZCode's Start Plan on this account serves glm-5.4; GLM-5.3-Flash is not among them","type":"api_error"}}`),
	}, types.ErrorCodeBadResponseBody, http.StatusBadGateway)
	effect, _ = ClassifyBreakerEffect(ssePlanExcluded)
	assert.Equal(t, BreakerModelUnavailable, effect)
	decision = DecideRelayRetry(c, ssePlanExcluded, 3)
	assert.Equal(t, "retry", decision.Action)
	assert.Equal(t, "model_unavailable_retry", decision.Reason)
	assert.False(t, ShouldDisableChannel(385, ssePlanExcluded), "套餐未包含模型属于网关级临时策略，不得触发整渠道不可逆禁用")
}
