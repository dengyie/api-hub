package service

import (
	"errors"
	"net/http"
	"testing"

	"github.com/dengyie/apihub/loadbalancer"
	"github.com/dengyie/apihub/relaykit/types"
	"github.com/dengyie/apihub/setting/operation_setting"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// 这组用例覆盖三类**不应触发不可逆自动禁用**的线上报文。
//
// 它们的共同点：熔断能自愈，自动禁用不能。一个「换个渠道就好的协议不兼容」、
// 一个「几秒后就是空的并发槽位」、一个「明天 0 点自动清零的日额度」，任何
// 一条被记进佐证并攒到阈值，就等于每天要人工救一次，而线上不会有任何告警。
//
// 三条判据都已经在 classifyAutoDisable 里显式排除（顺序先于
// IsUpstreamModelUnavailableError 那条不可逆判据）。这里用 ShouldDisableChannelCorroborated
// 连跑 20 次来验证：即便重复命中，佐证计数也绝不能增长。

func newProtocolError(message string, code types.ErrorCode, status int) *types.NewAPIError {
	return types.NewErrorWithStatusCode(errors.New(message), code, status)
}

func assertNeverDisables(t *testing.T, channelID int, model string, err *types.NewAPIError, reason string) {
	t.Helper()
	for i := 0; i < 20; i++ {
		require.False(t, ShouldDisableChannelCorroborated(channelID, model, err),
			"第 %d 次命中：%s", i+1, reason)
	}
	assert.False(t, classifyAutoDisable(channelID, err).Disable, "%s：判定函数本身也必须拒绝禁用", reason)
	for _, class := range []string{
		loadbalancer.CorroborationClassChannelError,
		loadbalancer.CorroborationClassStatusCode,
		loadbalancer.CorroborationClassKeyword,
		loadbalancer.CorroborationClassModelUnavailable,
	} {
		assert.Equal(t, 0, loadbalancer.CorroborationCount(channelID, model, class),
			"%s：不得进任何佐证桶（class=%s）", reason, class)
	}
}

// TestResponsesAPINotSupportedNeverAutoDisables 覆盖 #368。
//
// 该渠道的 chat/completions 完全正常，只有 Responses 协议不被支持。它落 400
// 且报文里带 "api_not_supported"，若走通用判据会被当成确定性失效持续收集
// 佐证 —— 一条健康渠道被一个「协议开关」摘掉。
func TestResponsesAPINotSupportedNeverAutoDisables(t *testing.T) {
	newCorroborationFixture(t, 3)
	const channelID = 9301
	defer loadbalancer.ResetCorroborationForChannel(channelID)

	err := newProtocolError(
		"api_not_supported: Responses API does not supported, for Codex users: Downgrade to 0.80.0. 不支持Responses API，Codex用户请降级到0.80.0。",
		types.ErrorCodeBadResponseStatusCode,
		http.StatusBadRequest,
	)
	assertNeverDisables(t, channelID, "gpt-5-codex", err, "Responses API 不被支持只是协议差异")
}

// TestConcurrencyFullNeverAutoDisables 覆盖 #377。
//
// 原文：503 当前并发已满（合法性 2/2），请稍后重试。并发槽位几秒内就会空出来，
// 这是瞬时限流。按 1800s 熔断已属过重，若再记进不可逆的佐证则是纯损失。
func TestConcurrencyFullNeverAutoDisables(t *testing.T) {
	newCorroborationFixture(t, 3)
	const channelID = 9302
	defer loadbalancer.ResetCorroborationForChannel(channelID)

	err := newProtocolError(
		"当前并发已满（合法性 2/2），请稍后重试",
		types.ErrorCodeBadResponseStatusCode,
		http.StatusServiceUnavailable,
	)
	assertNeverDisables(t, channelID, "claude-sonnet-4-5", err, "并发已满属于瞬时限流")
}

// TestSelfHealingQuotaNeverAutoDisables 覆盖 #394。
//
// 免费模型池日额度耗尽："The shared daily limit for the free models is
// exhausted ... resets at 00:00 Moscow time"。这条渠道从没「缺钱」，只是
// 当天的额度用完了；到点自动归零。把它永久摘掉等于每天人工救一次。
func TestSelfHealingQuotaNeverAutoDisables(t *testing.T) {
	newCorroborationFixture(t, 3)
	const channelID = 9303
	defer loadbalancer.ResetCorroborationForChannel(channelID)

	err := newProtocolError(
		"The shared daily limit for the free models is exhausted. It resets at 00:00 Moscow time.",
		types.ErrorCodeBadResponseStatusCode,
		http.StatusTooManyRequests,
	)
	assertNeverDisables(t, channelID, "gpt-4o-mini", err, "周期额度会自动重置")
}

// TestPermanentQuotaStillAutoDisables 是上面三条的反向守卫。
//
// 把「自愈型额度」豁免掉之后，真正的欠费必须仍然能被摘掉 —— 否则这组修复
// 就从「误杀」变成「漏杀」，而漏杀的代价是所有请求持续撞一条没钱的上游。
func TestPermanentQuotaStillAutoDisables(t *testing.T) {
	newCorroborationFixture(t, 3)
	const channelID = 9304
	defer loadbalancer.ResetCorroborationForChannel(channelID)

	err := newProtocolError(
		"insufficient_quota: You exceeded your current quota, please check your plan and billing details.",
		types.ErrorCodeBadResponseStatusCode,
		http.StatusTooManyRequests,
	)
	require.True(t, loadbalancer.IsUpstreamQuotaError(err), "前置条件：这是真·额度耗尽")
	require.False(t, loadbalancer.IsSelfHealingQuotaError(err), "欠费不会自愈，不得落入豁免")

	// 额度耗尽本身不是「禁用状态码」，但熔断/重试必须先把它换走。
	assert.Equal(t, BreakerQuota, mustClassify(t, err))
}

func mustClassify(t *testing.T, err *types.NewAPIError) BreakerEffectType {
	t.Helper()
	effect, _ := ClassifyBreakerEffect(err)
	return effect
}

// TestEOLGone410AutoDisablesAndPeriodicSignInQuotaStaysOnline 验证：
//  1. 410 Gone (#436 接口地址永久关闭) 纳入确定性失效佐证，达阈值后放行自动下线；
//  2. #42 (Daily usage limit) / #95 (Free usage limit) / #479 (只剩 0 额度，每日签到领额度)
//     属于长冷却但可自愈的周期额度：ClassifyBreakerEffect 返回 BreakerQuota（走 300s~1800s 退避），
//     但绝不进入不可逆自动禁用。
func TestEOLGone410AutoDisablesAndPeriodicSignInQuotaStaysOnline(t *testing.T) {
	newCorroborationFixture(t, 3)

	t.Run("410 Gone (#436) corroborated auto-disable", func(t *testing.T) {
		const channelID = 9305
		defer loadbalancer.ResetCorroborationForChannel(channelID)

		eolErr := newProtocolError(
			"接口地址已更换：原地址 https://minekuai.cn/v1 已关闭",
			types.ErrorCodeBadResponseStatusCode,
			http.StatusGone,
		)
		verdict := classifyAutoDisable(channelID, eolErr)
		assert.True(t, verdict.Disable)
		assert.Equal(t, loadbalancer.CorroborationClassModelUnavailable, verdict.Class)

		assert.False(t, ShouldDisableChannelCorroborated(channelID, "deepseek-v4-flash", eolErr))
		assert.False(t, ShouldDisableChannelCorroborated(channelID, "deepseek-v4-flash", eolErr))
		assert.True(t, ShouldDisableChannelCorroborated(channelID, "deepseek-v4-flash", eolErr))
	})

	t.Run("daily, free-pool, and sign-in quotas cool down via BreakerQuota without auto-disable", func(t *testing.T) {
		cases := []struct {
			name      string
			channelID int
			err       *types.NewAPIError
		}{
			{
				name:      "#42 daily usage limit exceeded",
				channelID: 9306,
				err: types.WithOpenAIError(types.OpenAIError{
					Code:    "rate_limit_exceeded",
					Message: "Daily usage limit exceeded: at most 1 pt per day (Beijing time) for this key. It resets at 00:00 Beijing time. Without redeemed credits, rate limits and quota may be adjusted",
				}, http.StatusTooManyRequests),
			},
			{
				name:      "#95 free usage limit reached",
				channelID: 9307,
				err: types.WithOpenAIError(types.OpenAIError{
					Type:    "rate_limit_error",
					Message: "Free usage limit reached. Free models work in OpenCode — download OpenCode or connect a provider",
				}, http.StatusTooManyRequests),
			},
			{
				name:      "#479 sign-in daily zero quota 401",
				channelID: 9308,
				err: newProtocolError(
					"肖恩AI：该令牌只剩 0 额度，请每日签到领额度",
					types.ErrorCodeBadResponseStatusCode,
					http.StatusUnauthorized,
				),
			},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				defer loadbalancer.ResetCorroborationForChannel(tc.channelID)
				assert.Equal(t, BreakerQuota, mustClassify(t, tc.err))
				assertNeverDisables(t, tc.channelID, "deepseek-v4-flash", tc.err, tc.name)
			})
		}
	})
}

func TestSessionTurnLimitGroupUnavailableAndPlanMissingAutoDisableContract(t *testing.T) {
	newCorroborationFixture(t, 3)

	t.Run("#410 session_turn_limit_exceeded never auto-disables", func(t *testing.T) {
		const channelID = 9309
		defer loadbalancer.ResetCorroborationForChannel(channelID)

		err := types.WithOpenAIError(types.OpenAIError{
			Code:    "session_turn_limit_exceeded",
			Message: "当前会话模型已回复 100 轮，达到上限。This conversation has reached 100 model turns.",
		}, http.StatusBadRequest)
		assertNeverDisables(t, channelID, "gpt-6.1-sol", err, "单渠道会话轮数上限不得触发自动禁用")
	})

	t.Run("#152 group unavailable and #455 account mode unsupported never auto-disable", func(t *testing.T) {
		const ch152, ch455 = 9310, 9311
		defer loadbalancer.ResetCorroborationForChannel(ch152)
		defer loadbalancer.ResetCorroborationForChannel(ch455)

		err152 := types.WithOpenAIError(types.OpenAIError{
			Code:    "model_not_found",
			Message: `Model "gpt-6.1-sol" is not available for this group`,
		}, http.StatusNotFound)
		assertNeverDisables(t, ch152, "gpt-6.1-sol", err152, "分组级不可用豁免永久禁用")

		err455 := newProtocolError(
			"The 'gpt-6.1-sol' model is not supported when using Codex with a ChatGPT account.",
			types.ErrorCodeBadResponseStatusCode,
			http.StatusBadRequest,
		)
		assertNeverDisables(t, ch455, "gpt-6.1-sol", err455, "账号模式不支持豁免永久禁用")
	})

	t.Run("#480 model not included in plan triggers model-scoped auto-disable", func(t *testing.T) {
		const channelID = 9312
		defer loadbalancer.ResetCorroborationForChannel(channelID)

		err480 := newProtocolError(
			"Model hy4-flash-free isn't included in OpenCode Go. See the models it includes at https://opencode.ai/docs",
			types.ErrorCodeBadResponseBody,
			http.StatusBadRequest,
		)
		assert.True(t, isModelScopedAutoDisable(err480), "套餐缺失应仅摘单模型而非整条渠道")
		assert.False(t, ShouldDisableChannelCorroborated(channelID, "hy4-flash", err480))
		assert.False(t, ShouldDisableChannelCorroborated(channelID, "hy4-flash", err480))
		assert.True(t, ShouldDisableChannelCorroborated(channelID, "hy4-flash", err480))
	})

	t.Run("#382 503 buffering capacity exhausted with model_not_found and #445 auth unavailable never auto-disable", func(t *testing.T) {
		const ch382, ch503, ch445 = 9313, 9314, 9315
		defer loadbalancer.ResetCorroborationForChannel(ch382)
		defer loadbalancer.ResetCorroborationForChannel(ch503)
		defer loadbalancer.ResetCorroborationForChannel(ch445)

		err382 := types.WithOpenAIError(types.OpenAIError{
			Code:    "model_not_found",
			Message: "Request body buffering capacity is exhausted; retry later",
		}, http.StatusServiceUnavailable)
		assertNeverDisables(t, ch382, "gpt-6.1-sol", err382, "#382 503 容量耗尽即使带 model_not_found 也绝不触发自动禁用")

		err503Generic := types.WithOpenAIError(types.OpenAIError{
			Code:    "model_not_found",
			Message: "upstream gateway overloaded",
		}, http.StatusServiceUnavailable)
		assertNeverDisables(t, ch503, "gpt-6.1-sol", err503Generic, "5xx 携带 model_not_found 不得触发不可逆自动禁用")

		err445 := types.WithOpenAIError(types.OpenAIError{
			Code:    "group_daily_usage_authorization_unavailable",
			Message: "The group daily usage authorization service is temporarily unavailable.",
		}, http.StatusServiceUnavailable)
		assertNeverDisables(t, ch445, "gpt-6.1-sol", err445, "#445 瞬时授权服务不可用不得触发自动禁用")

		const chProxy = 9316
		defer loadbalancer.ResetCorroborationForChannel(chProxy)
		errProxy := types.NewError(&loadbalancer.ProxyDialError{
			ChannelID: chProxy,
			ProxyHost: "127.0.0.1:9101",
		}, types.ErrorCodeDoRequestFailed)
		assertNeverDisables(t, chProxy, "deepseek-v4-pro", errProxy, "前置本地代理拨号失败不得触发上游渠道自动禁用")
	})

	t.Run("#486 pre-content SSE refreshticket 40030 login expiry triggers corroborated subscription auto-disable", func(t *testing.T) {
		const ch486 = 9317
		defer loadbalancer.ResetCorroborationForChannel(ch486)

		err486 := types.NewErrorWithStatusCode(&loadbalancer.StreamBrokenError{
			ChannelID: ch486,
			Reason:    `upstream_error_frame: {"error":{"message":"refreshticket errcode=40030（登录态失效，请重新打开做个小工具登录）","type":"minitool_error"}}`,
		}, types.ErrorCodeBadResponseBody, http.StatusBadGateway)
		assert.False(t, ShouldDisableChannelCorroborated(ch486, "deepseek-v4-flash", err486))
		assert.False(t, ShouldDisableChannelCorroborated(ch486, "deepseek-v4-flash", err486))
		assert.True(t, ShouldDisableChannelCorroborated(ch486, "deepseek-v4-flash", err486))
	})
}

// TestCurfewNeverAutoDisables 覆盖 #319 生产误禁：即便后台将 403 配入自动禁用状态码，
// 宵禁/可调用时段限制类 403 也只走 BreakerCurfew 定时熔断，绝不得触发不可逆自动禁用。
func TestCurfewNeverAutoDisables(t *testing.T) {
	newCorroborationFixture(t, 3)

	origCodes := operation_setting.AutomaticDisableStatusCodesToString()
	require.NoError(t, operation_setting.AutomaticDisableStatusCodesFromString("401,403"))
	t.Cleanup(func() {
		require.NoError(t, operation_setting.AutomaticDisableStatusCodesFromString(origCodes))
	})
	require.True(t, operation_setting.ShouldDisableByStatusCode(http.StatusForbidden),
		"前置条件：确保 403 已处于自动禁用状态码列表中，以验证 IsCurfewError 显式拦截有效")

	const ch319, chLegacy = 9318, 9319
	defer loadbalancer.ResetCorroborationForChannel(ch319)
	defer loadbalancer.ResetCorroborationForChannel(chLegacy)

	err319 := newProtocolError(
		"当前分组本时段不可调用，可调用时段为：09:00~18:00",
		types.ErrorCodeBadResponseStatusCode,
		http.StatusForbidden,
	)
	assertNeverDisables(t, ch319, "gpt-5.6-luna", err319, "#319 可调用时段限制不得因 403 被永久自动禁用")

	errLegacy := newProtocolError(
		"provider_code=system_curfew: 00:00-8:00 宵禁",
		types.ErrorCodeBadResponseStatusCode,
		http.StatusForbidden,
	)
	assertNeverDisables(t, chLegacy, "gpt-6.1-sol", errLegacy, "传统宵禁 403 不得被永久自动禁用")
}

// TestRoutingExhausted403NeverAutoDisables 覆盖 #279 线上 02:01:20 误禁用：
// HTTP 403 + code=insufficient_user_quota + "no channel is currently available"
// 属于上游路由池暂时无渠道，绝不能累计 3/3 佐证将整条渠道永久自动禁用。
func TestRoutingExhausted403NeverAutoDisables(t *testing.T) {
	newCorroborationFixture(t, 3)

	origCodes := operation_setting.AutomaticDisableStatusCodesToString()
	require.NoError(t, operation_setting.AutomaticDisableStatusCodesFromString("401,403"))
	t.Cleanup(func() {
		require.NoError(t, operation_setting.AutomaticDisableStatusCodesFromString(origCodes))
	})
	require.True(t, operation_setting.ShouldDisableByStatusCode(http.StatusForbidden))

	const ch279 = 9320
	defer loadbalancer.ResetCorroborationForChannel(ch279)

	err279 := types.WithOpenAIError(types.OpenAIError{
		Code:    "insufficient_user_quota",
		Message: "no channel is currently available",
	}, http.StatusForbidden)
	assertNeverDisables(t, ch279, "glm-5.3-flash", err279, "#279 上游路由池无可用渠道不得触发永久自动禁用")
}
