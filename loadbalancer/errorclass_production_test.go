package loadbalancer

import (
	"errors"
	"net/http"
	"testing"
	"time"

	"github.com/dengyie/apihub/relaykit/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// 本文件把四类**线上实测过**的上游报文钉在分类器上。每一类都对应一次
// 真实的误判，且误判后果彼此不同：
//
//	#274 跨账号推理水合失败  —— 不剥密文、不换渠道，多轮历史每次重放都失败
//	Codex 会话身份冲突       —— 落在 400 就按参数错误停掉重试
//	#368 Responses 不支持    —— 被当成「模型不存在」持续收集不可逆禁用佐证
//	#377 / #394 周期与并发额度 —— 被当成欠费，攒够佐证把健康渠道摘掉
//
// 报文一律逐字取自生产日志/工单，不加工：分类器靠子串匹配活着，只有原文
// 才能证明它认得住。

func newTextError(message string, statusCode int) *types.NewAPIError {
	return types.NewErrorWithStatusCode(errors.New(message), types.ErrorCodeBadResponseBody, statusCode)
}

// TestHydrationErrorWording_Issue274 覆盖 #274 的两种措辞。
//
// 生产日志里同一件事有两种说法：
//  1. 经典措辞 "encrypted content ... could not be verified + reasoning hydration failed"；
//  2. 「这个 item 是在另一个 OpenAI 资源下创建的，必须用创建它的资源访问」——
//     一个字都不含 hydration，旧判据完全认不出。
func TestHydrationErrorWording_Issue274(t *testing.T) {
	cases := []struct {
		name    string
		message string
		want    bool
	}{
		{
			name:    "经典 encrypted content 校验失败",
			message: "The encrypted content for item rs_07f1 could not be verified. Reason: reasoning hydration failed: Encrypted content could not be decrypted or parsed.",
			want:    true,
		},
		{
			name:    "OpenAI 资源归属不一致",
			message: "This item was created under a different OpenAI resource. Please use the same resource that created the item to access it.",
			want:    true,
		},
		{
			name:    "中文解密失败",
			message: "该加密内容无法解密，请移除历史推理项后重试。",
			want:    true,
		},
		{
			name:    "无关 400 不得误认",
			message: "Invalid API key provided: sk-xxx",
			want:    false,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := newTextError(tc.message, http.StatusBadRequest)
			assert.Equal(t, tc.want, IsReasoningHydrationError(err))
			if tc.want {
				// 水合失败绝不能落进「中继代理失效」，否则一次跨账号历史
				// 就把整条渠道熔了。
				assert.False(t, IsUpstreamRelayError(err), "水合失败不是中继代理故障")
			}
		})
	}

	// 结构化字段里的措辞同样要认：部分中转站把原文塞进 error.message，
	// 而 Error() 只回一个泛化外壳。
	structured := types.NewErrorWithStatusCode(errors.New("upstream error"), types.ErrorCodeBadResponseBody, http.StatusBadRequest)
	structured.RelayError = types.OpenAIError{
		Type:    "invalid_request_error",
		Message: "This item was created under a different OpenAI resource. Please use the same resource that created the item to access it.",
	}
	assert.True(t, IsReasoningHydrationError(structured), "结构化 message 里的措辞也必须识别")
}

// TestCodexSessionIdentityConflictIsRetryable 钉住 Codex 会话身份冲突。
//
// 上游原话（生产实测）：
//
//	code: codex_session_identity_conflict
//	message: 会话标识、来源或请求类型字段存在冲突
//
// 它落 400，但成因是「同一会话被复用到不同身份」，换渠道/重连即自愈。
// 一旦被当成普通 400 停掉重试，客户端只会拿到一个无法自救的 400。
func TestCodexSessionIdentityConflictIsRetryable(t *testing.T) {
	cases := []string{
		"codex_session_identity_conflict: 会话标识、来源或请求类型字段存在冲突",
		"会话标识、来源或请求类型字段存在冲突",
		"session identity conflict detected for this request",
	}
	for _, message := range cases {
		t.Run(message, func(t *testing.T) {
			err := newTextError(message, http.StatusBadRequest)
			assert.True(t, IsCodexValidationBadRequest(err), "身份冲突必须可重试")
			assert.False(t, IsUpstreamRelayError(err), "身份冲突不是渠道故障")
		})
	}

	// 结构化 code 单独出现时也要认（上游只回 code，不回中文描述）。
	structured := types.NewErrorWithStatusCode(errors.New("bad request"), types.ErrorCodeBadResponseBody, http.StatusBadRequest)
	structured.RelayError = types.OpenAIError{Type: "invalid_request_error", Code: "codex_session_identity_conflict", Message: "bad request"}
	assert.True(t, IsCodexValidationBadRequest(structured))

	// 反向守卫：普通 400 不能被这条判据吞掉，否则所有客户端错误都会被
	// 白白换渠道重试一整轮。
	assert.False(t, IsCodexValidationBadRequest(newTextError("Invalid API key provided", http.StatusBadRequest)))
}

// TestResponsesAPINotSupported_Issue368 钉住 #368。
//
// 生产实测（cpolar 隧道后的 Codex 兼容层）：
//
//	400 api_not_supported
//	Responses API does not supported, for Codex users: Downgrade to 0.80.0.
//	| 不支持Responses API，Codex用户请降级到0.80.0。
func TestResponsesAPINotSupported_Issue368(t *testing.T) {
	const message = "api_not_supported: Responses API does not supported, for Codex users: Downgrade to 0.80.0. 不支持Responses API，Codex用户请降级到0.80.0。"
	err := newTextError(message, http.StatusBadRequest)

	assert.True(t, IsResponsesAPINotSupportedError(err))
	// 这条判据的全部意义在于：模型在、协议不在。
	assert.False(t, IsUpstreamModelUnavailableError(err),
		"必须与「模型不存在」区分开 —— 后者不可逆自动禁用，前者只是换个渠道")
	// 也不是参数问题：报文里的 "does not supported" 会被散文化模式误抓成
	// 参数名 "ed"，进而学到一条不存在的裁剪，并绕开本次新增的模型级冷却。
	param, ok := IsParamNotSupportedError(err)
	assert.False(t, ok, "不得被误判成参数不支持，误抓到的参数名是 %q", param)

	// 只认 Responses 的那个 chunk，别的 api_not_supported 不在此列。
	assert.False(t, IsResponsesAPINotSupportedError(newTextError("api_not_supported: model not supported", http.StatusBadRequest)))
}

// TestConcurrencyFullIsRateLimit_Issue377 钉住 #377。
//
// 原文：503 当前并发已满（合法性 2/2），请稍后重试。
// 它是**并发槽位瞬时打满**，与账号额度无关，几秒内即自愈。误判成额度耗尽
// 会按 1800s 硬熔断，误判成中继代理故障会熔整条渠道，两种都会把一条健康
// 渠道踢出轮转。
func TestConcurrencyFullIsRateLimit_Issue377(t *testing.T) {
	for _, message := range []string{
		"当前并发已满（合法性 2/2），请稍后重试",
		"当前并发已满（6/6），请稍后重试",
		"concurrency limit reached, please retry later",
	} {
		t.Run(message, func(t *testing.T) {
			err := newTextError(message, http.StatusServiceUnavailable)
			assert.True(t, IsUpstreamRateLimitError(err), "并发打满属于瞬时限流")
			assert.False(t, IsUpstreamQuotaError(err), "不得当成额度耗尽")
			assert.False(t, IsUpstreamRelayError(err), "不得当成渠道故障熔整条渠道")
		})
	}
}

// TestSelfHealingQuota_Issues394 钉住「会自动重置的额度」。
//
// 这类额度耗尽**不做任何动作它自己就会好**，因此绝不能计入不可逆的自动
// 禁用判据；而真正的欠费（insufficient_quota）仍然必须能识别出来。
func TestSelfHealingQuota_Issues394(t *testing.T) {
	selfHealing := []string{
		"The shared daily limit for the free models is exhausted. It resets at 00:00 Moscow time.",
		"free_daily_limit_exceeded",
		"今日可用额度不足，请明天再试",
		"quota_7d exceeded",
		"Daily usage limit exceeded, please try again in 24 hours",
		"Throttling.BurstRate: Rate exceeded",
		"You have hit your weekly limit. Resets in 3 days.",
	}
	for _, message := range selfHealing {
		t.Run("self-healing/"+message, func(t *testing.T) {
			assert.True(t, IsSelfHealingQuotaError(newTextError(message, http.StatusTooManyRequests)))
		})
	}

	// 反向守卫：真正的欠费不会自愈，必须留给自动禁用那条路。
	permanent := []string{
		"insufficient_quota: You exceeded your current quota, please check your plan and billing details.",
		"Incorrect API key provided",
	}
	for _, message := range permanent {
		t.Run("permanent/"+message, func(t *testing.T) {
			assert.False(t, IsSelfHealingQuotaError(newTextError(message, http.StatusTooManyRequests)),
				"欠费不会自愈，不能豁免自动禁用")
		})
	}
}

// TestParseMaxCompletionTokensLimitRangeWording 覆盖 #394 的另一种报文：
// 上游不给「supports at most」，而是给一个闭区间。
//
//	For this route max_tokens must be an integer from 1 to 65536.
//
// 旧正则只认 "supports at most N"，这类报文完全解析不到，于是学习从未发生，
// 后续每个请求继续原样 400。
func TestParseMaxCompletionTokensLimitRangeWording(t *testing.T) {
	cases := []struct {
		message string
		want    uint
		ok      bool
	}{
		{"For this route max_tokens must be an integer from 1 to 65536.", 65536, true},
		{"max_output_tokens must be an integer between 1 and 8192", 8192, true},
		{"max_completion_tokens is too large: 384000. This model supports at most 262144 completion tokens.", 262144, true},
		{"max_tokens: 999999 is greater than the maximum value of 65536", 65536, true},
		{"invalid request: missing field model", 0, false},
	}
	for _, tc := range cases {
		t.Run(tc.message, func(t *testing.T) {
			limit, ok := ParseMaxCompletionTokensLimit(newTextError(tc.message, http.StatusBadRequest))
			require.Equal(t, tc.ok, ok)
			assert.Equal(t, tc.want, limit)
		})
	}
}

// TestInvalidSubscriptionIsPermission_Issue365 钉住 2026-11-15 生产故障（渠道
// #365 火山方舟 CodingPlan）。上游报文（账号 id 与 url 已脱敏，其余逐字）：
//
//	HTTP 400 {"error":{"code":"InvalidSubscription","message":"Your account
//	(2130009832) does not have a valid CodingPlan subscription, or your
//	subscription has expired. ...","type":"upstream_error"}}
//
// 修复前它在全部分类器上漏判，落入 status_not_retryable 提前终止：不换渠道、
// 不熔断，失效渠道留在轮转里十秒一次反复接流量（00:45-00:46 累计 462 次）。
// 订阅失效是渠道账号的套餐问题，与 "not supported by TokenPlan" 同族，必须
// 归入权限分类。
func TestInvalidSubscriptionIsPermission_Issue365(t *testing.T) {
	const message = "Your account (2130009832) does not have a valid CodingPlan subscription, or your subscription has expired. Please visit https://***.com/***/***?OpenModelVisible=false&tab=CodingPlan to review your subscription status or complete the subscription or renewal process.  Request id: 021794753211131bba9dcb446c9769753d8e06563bdd07fd0f77a"

	// 消息措辞路径：中转站可能抹掉结构化 code 只留描述。
	msgErr := newTextError(message, http.StatusBadRequest)
	assert.True(t, IsUpstreamPermissionError(msgErr), "订阅失效描述必须归入权限分类")
	// 并入 relay 分类是既有口径（IsUpstreamRelayError 透传 permission）。
	assert.True(t, IsUpstreamRelayError(msgErr))

	// 结构化 code 路径：RelayErrorHandler 把上游 JSON 解析成 OpenAIError 后
	// code=InvalidSubscription。消息可能被改写，code 是更稳的信号。
	structured := types.NewErrorWithStatusCode(errors.New(message), types.ErrorCodeBadResponseStatusCode, http.StatusBadRequest)
	structured.RelayError = types.OpenAIError{Code: "InvalidSubscription", Message: message, Type: ""}
	assert.True(t, IsUpstreamPermissionError(structured), "结构化 code=InvalidSubscription 必须识别")

	snakeCode := types.NewErrorWithStatusCode(errors.New("subscription unavailable"), types.ErrorCodeBadResponseStatusCode, http.StatusBadRequest)
	snakeCode.RelayError = types.OpenAIError{Code: "invalid_subscription", Message: "subscription unavailable"}
	assert.True(t, IsUpstreamPermissionError(snakeCode))

	// 反向守卫：普通参数错误 400 不因这些新增措辞被误认成订阅失效。注意
	// "Invalid parameter" 不含 "does not have a valid"，但这条同时验证新增
	// 措辞没有扩大到任意 "subscription" 子串。
	assert.False(t, IsUpstreamPermissionError(newTextError("Invalid parameter: 'temperature' must be between 0 and 2", http.StatusBadRequest)))
	assert.False(t, IsUpstreamPermissionError(newTextError("subscription plan details are available at example.com", http.StatusBadRequest)))
	// "subscription has expired" 措辞必须带主语 "your"（生产报文原文）才认：
	// 无主语的巧合文本（如上游回传的续订提醒片段）不构成渠道账号订阅失效的
	// 证据，误纳会把健康渠道熔断 1800s 级别。
	assert.False(t, IsUpstreamPermissionError(newTextError("renewal reminder: subscription has expired last month, see docs", http.StatusBadRequest)))
	assert.True(t, IsUpstreamPermissionError(newTextError("your subscription has expired", http.StatusBadRequest)))
}

// TestIsUpstreamSubscriptionInvalidError 单一判定源：熔断侧与自动禁用侧共用
// 的订阅失效判据（2026-11-16 深修导出为公共函数）。此前措辞内联在
// IsUpstreamPermissionError 里，自动禁用侧四条判据对 400+InvalidSubscription
// 全漏——渠道 #365 全天 821 次 400 在「熔断→自愈→回池→再 400」里打转，
// 永不退池。本测试钉住：函数独立可用、与 IsUpstreamPermissionError 同源、
// 反向不误伤。
func TestIsUpstreamSubscriptionInvalidError(t *testing.T) {
	const message = "Your account (2130009832) does not have a valid CodingPlan subscription, or your subscription has expired. Please visit https://***.com/***/***?OpenModelVisible=false&tab=CodingPlan to review your subscription status or complete the subscription or renewal process.  Request id: 021794753211131bba9dcb446c9769753d8e06563bdd07fd0f77a"

	// 生产原文（措辞路径）。
	msgErr := newTextError(message, http.StatusBadRequest)
	assert.True(t, IsUpstreamSubscriptionInvalidError(msgErr))
	assert.True(t, IsUpstreamPermissionError(msgErr), "与熔断侧同源：措辞命中必须同时归入权限分类")

	// 结构化 code 路径：消息可能被中转站改写，code 是更稳的信号。
	structured := types.NewErrorWithStatusCode(errors.New("subscription unavailable"), types.ErrorCodeBadResponseStatusCode, http.StatusBadRequest)
	structured.RelayError = types.OpenAIError{Code: "InvalidSubscription", Message: "subscription unavailable", Type: ""}
	assert.True(t, IsUpstreamSubscriptionInvalidError(structured), "结构化 code=InvalidSubscription 必须识别")
	assert.True(t, IsUpstreamPermissionError(structured))

	snakeCode := types.NewErrorWithStatusCode(errors.New("subscription unavailable"), types.ErrorCodeBadResponseStatusCode, http.StatusBadRequest)
	snakeCode.RelayError = types.OpenAIError{Code: "invalid_subscription", Message: "subscription unavailable"}
	assert.True(t, IsUpstreamSubscriptionInvalidError(snakeCode))

	// 2026-11-29 生产原文（渠道 #440，HTTP 402）：组织无有效订阅，须人工续订。
	noSub := newTextError("Your organization has no active subscription. Choose a plan to send requests, or contact support.", http.StatusPaymentRequired)
	assert.True(t, IsUpstreamSubscriptionInvalidError(noSub))
	assert.True(t, IsUpstreamPermissionError(noSub))
	assert.False(t, IsUpstreamSubscriptionInvalidError(newTextError("plans without an active subscription are listed in the docs", http.StatusBadRequest)))

	// 反向守卫：nil、普通 400、参数错误、无主语措辞、非订阅的权限错误。
	assert.False(t, IsUpstreamSubscriptionInvalidError(nil))
	assert.False(t, IsUpstreamSubscriptionInvalidError(newTextError("Invalid parameter: 'temperature' must be between 0 and 2", http.StatusBadRequest)))
	assert.False(t, IsUpstreamSubscriptionInvalidError(newTextError("subscription plan details are available at example.com", http.StatusBadRequest)))
	assert.False(t, IsUpstreamSubscriptionInvalidError(newTextError("renewal reminder: subscription has expired last month, see docs", http.StatusBadRequest)))
	// 无主语措辞与 group/TokenPlan 类权限错误：permission 认，subscription 不认。
	assert.False(t, IsUpstreamSubscriptionInvalidError(newTextError("无权访问 按量分组 分组", http.StatusForbidden)))
	permOnly := newTextError("deepseek-v4-flash is not supported by TokenPlan", http.StatusBadRequest)
	assert.True(t, IsUpstreamPermissionError(permOnly))
	assert.False(t, IsUpstreamSubscriptionInvalidError(permOnly),
		"TokenPlan 不支持≠订阅过期：前者可能是模型映射配置问题，不进自动禁用")
}

// TestPeriodicQuota429AndGroupExhaustedProduction 覆盖 DeepSeek 故障实证：
//   - #42 (429 + code=rate_limit_exceeded + "rate limits and quota may be adjusted" 页脚)
//   - #95 (429 + type=rate_limit_error + "Free usage limit reached...")
//   - #65 (400 + "matched user group has no available model instance")
//
// 日额度与免费池耗尽不得因泛化的 rate_limit 包装而降级为 15s~30s 限流短冷却；
// 明确含 rpm/tpm 的瞬时限流仍由 TestIsUpstreamRateLimitError 守卫归 RateLimit。
func TestPeriodicQuota429AndGroupExhaustedProduction(t *testing.T) {
	ch42 := types.WithOpenAIError(types.OpenAIError{
		Code:    "rate_limit_exceeded",
		Message: "Daily usage limit exceeded: at most 1 pt per day (Beijing time) for this key. It resets at 00:00 Beijing time. Without redeemed credits, rate limits and quota may be adjusted",
	}, http.StatusTooManyRequests)
	assert.True(t, IsUpstreamQuotaError(ch42), "#42 日额度耗尽应走 Quota 长退避")
	assert.False(t, IsUpstreamRateLimitError(ch42), "#42 不得因页脚与泛化 code 误落 30s 限流")
	assert.True(t, IsSelfHealingQuotaError(ch42), "#42 到点自愈不得触发永久禁用")

	ch95 := types.WithOpenAIError(types.OpenAIError{
		Type:    "rate_limit_error",
		Message: "Free usage limit reached. Free models work in OpenCode — download OpenCode or connect a provider",
	}, http.StatusTooManyRequests)
	assert.True(t, IsUpstreamQuotaError(ch95), "#95 免费额度耗尽应走 Quota 长退避")
	assert.False(t, IsUpstreamRateLimitError(ch95), "#95 不得因泛化 type 误落 15s 限流")
	assert.True(t, IsSelfHealingQuotaError(ch95), "#95 周期免费额度不得触发永久禁用")

	ch65 := newTextError("matched user group has no available model instance", http.StatusBadRequest)
	assert.True(t, IsRoutingExhaustedError(ch65), "#65 分组无可用实例应豁免不可逆禁用")
	assert.True(t, IsUpstreamRelayError(ch65), "#65 应触发换渠道重试与模型级熔断")
}

// TestSessionTurnLimitAndModelUnavailableProduction 覆盖全站 72h 故障盘点提取的真实报文：
//   - #410: HTTP 400 code=session_turn_limit_exceeded（单渠道会话 100/105 轮上限）
//   - #152: HTTP 404 code=model_not_found（Model "gpt-6.1-sol" is not available for this group）
//   - #455: HTTP 400 The 'gpt-6.1-sol' model is not supported when using Codex with a ChatGPT account.
//   - #480: HTTP 400 Model hy4-flash-free isn't included in OpenCode Go.
//   - #386: HTTP 429 WorkBuddy: 额度已用尽...
func TestSessionTurnLimitAndModelUnavailableProduction(t *testing.T) {
	ch410 := types.WithOpenAIError(types.OpenAIError{
		Code:    "session_turn_limit_exceeded",
		Message: "当前会话模型已回复 100 轮，达到上限。Codex 请输入 /compact 压缩上下文后继续，或输入 /new 新开会话；其他客户端请新建对话。This conversation has reached 100 model turns.",
	}, http.StatusBadRequest)
	assert.True(t, IsUpstreamSessionTurnLimitError(ch410))
	assert.False(t, IsUpstreamRelayError(ch410), "会话轮数上限渠道本身健康，不得按中继故障熔断")
	assert.False(t, IsUpstreamModelUnavailableError(ch410))
	assert.False(t, IsUpstreamSessionTurnLimitError(newTextError("Invalid request parameter", http.StatusBadRequest)))

	ch152 := types.WithOpenAIError(types.OpenAIError{
		Code:    "model_not_found",
		Message: `Model "gpt-6.1-sol" is not available for this group`,
	}, http.StatusNotFound)
	assert.True(t, IsUpstreamGatewayModelDisabled(ch152))
	assert.True(t, IsUpstreamModelUnavailableError(ch152))

	codeOnlyNotFound := types.WithOpenAIError(types.OpenAIError{
		Code:    "model_not_found",
		Message: "resource unavailable",
	}, http.StatusNotFound)
	assert.True(t, IsUpstreamModelUnavailableError(codeOnlyNotFound), "结构化 code=model_not_found 必须识别")

	routingWithCode := types.WithOpenAIError(types.OpenAIError{
		Code:    "model_not_found",
		Message: "No available channel for model gpt-6.1-sol under group default",
	}, http.StatusServiceUnavailable)
	assert.False(t, IsUpstreamModelUnavailableError(routingWithCode), "路由池耗尽即使带 model_not_found 也绝不能落入永久模型禁用")

	ch455 := newTextError("The 'gpt-6.1-sol' model is not supported when using Codex with a ChatGPT account.", http.StatusBadRequest)
	assert.True(t, IsUpstreamGatewayModelDisabled(ch455))
	assert.True(t, IsUpstreamModelUnavailableError(ch455))

	ch480 := newTextError("Model hy4-flash-free isn't included in OpenCode Go. See the models it includes at https://opencode.ai/docs", http.StatusBadRequest)
	assert.False(t, IsUpstreamGatewayModelDisabled(ch480))
	assert.True(t, IsUpstreamModelUnavailableError(ch480))

	ch386 := newTextError("WorkBuddy: 额度已用尽，请访问以下链接，购买加量包以获取更多额度", http.StatusTooManyRequests)
	assert.True(t, IsUpstreamQuotaError(ch386))

	// 2026-12-03 #382 HTTP 503 + 结构化 code=model_not_found（瞬时请求缓冲容量耗尽）
	ch382 := types.WithOpenAIError(types.OpenAIError{
		Code:    "model_not_found",
		Message: "Request body buffering capacity is exhausted; retry later",
	}, http.StatusServiceUnavailable)
	assert.True(t, IsUpstreamCapacityError(ch382))
	assert.True(t, IsUpstreamRateLimitError(ch382))
	assert.False(t, IsUpstreamModelUnavailableError(ch382), "503 容量耗尽即使带 code=model_not_found 也绝不能误判为永久模型不可用")

	// 任意 5xx + code=model_not_found 均不得落入永久模型不可用
	generic503ModelNotFound := types.WithOpenAIError(types.OpenAIError{
		Code:    "model_not_found",
		Message: "upstream gateway overloaded",
	}, http.StatusServiceUnavailable)
	assert.False(t, IsUpstreamModelUnavailableError(generic503ModelNotFound))

	// 2026-12-03 #445 HTTP 503 + code=group_daily_usage_authorization_unavailable
	ch445 := types.WithOpenAIError(types.OpenAIError{
		Code:    "group_daily_usage_authorization_unavailable",
		Message: "The group daily usage authorization service is temporarily unavailable.",
	}, http.StatusServiceUnavailable)
	assert.True(t, IsUpstreamRelayError(ch445))
	assert.False(t, IsUpstreamModelUnavailableError(ch445))

	// 2026-12-03 #486 前置 SSE 登录态失效（refreshticket errcode=40030）
	ch486 := types.NewErrorWithStatusCode(&StreamBrokenError{
		ChannelID: 486,
		Reason:    `upstream_error_frame: {"error":{"message":"refreshticket errcode=40030（登录态失效，请重新打开做个小工具登录）","type":"minitool_error"}}`,
	}, types.ErrorCodeBadResponseBody, http.StatusBadGateway)
	assert.True(t, IsUpstreamSubscriptionInvalidError(ch486))
	assert.True(t, IsUpstreamPermissionError(ch486))
}

// TestCurfewErrorAndDynamicEndTime 覆盖 #319 生产误禁事故：
// 上游返回 HTTP 403 "当前分组本时段不可调用，可调用时段为：09:00~18:00"。
// 分类器必须识别时段限制并按可调用窗口起始时刻计算恢复时间，而非回落早 8 点或被当作 403 永久禁用。
func TestCurfewErrorAndDynamicEndTime(t *testing.T) {
	loc := shanghaiLocation()
	ch319 := newTextError("当前分组本时段不可调用，可调用时段为：09:00~18:00", http.StatusForbidden)
	assert.True(t, IsCurfewError(ch319), "#319 可调用时段限制必须识别为宵禁类错误")

	// 反向守卫：非 403 不应归类为 Curfew
	assert.False(t, IsCurfewError(newTextError("当前分组本时段不可调用，可调用时段为：09:00~18:00", http.StatusBadRequest)))
	assert.False(t, IsCurfewError(newTextError("当前分组本时段不可调用，可调用时段为：09:00~18:00", http.StatusInternalServerError)))

	// 晚间 21:54 -> 次日 09:00
	nightNow := time.Date(2026, 12, 3, 21, 54, 29, 0, loc)
	assert.Equal(t, time.Date(2026, 12, 4, 9, 0, 0, 0, loc), CurfewEndTimeForError(ch319, nightNow))

	// 凌晨 02:30 -> 当日 09:00
	dawnNow := time.Date(2026, 12, 4, 2, 30, 0, 0, loc)
	assert.Equal(t, time.Date(2026, 12, 4, 9, 0, 0, 0, loc), CurfewEndTimeForError(ch319, dawnNow))

	// 刚过开放时刻 09:01 仍被拒收 -> 短避让 2 分钟，不得误睡 24 小时
	skewNow := time.Date(2026, 12, 4, 9, 1, 0, 0, loc)
	assert.Equal(t, skewNow.Add(2*time.Minute), CurfewEndTimeForError(ch319, skewNow))

	// 传统宵禁区间 00:00-8:00 仍取 08:00
	legacyCurfew := newTextError("system_curfew: 00:00-8:00 宵禁", http.StatusForbidden)
	assert.True(t, IsCurfewError(legacyCurfew))
	assert.Equal(t, time.Date(2026, 12, 4, 8, 0, 0, 0, loc), CurfewEndTimeForError(legacyCurfew, dawnNow))

	// 无时间范围文案回落默认早 8 点
	noRange := newTextError("provider_code=system_curfew", http.StatusForbidden)
	assert.Equal(t, time.Date(2026, 12, 4, 8, 0, 0, 0, loc), CurfewEndTimeForError(noRange, dawnNow))

	// 对抗用例 1：“不可调用时段”否定前缀不得被可调用时段正则反噬，应取结束时刻 08:00
	negPrefix := newTextError("不可调用时段为：00:00~08:00", http.StatusForbidden)
	assert.True(t, IsCurfewError(negPrefix))
	assert.Equal(t, time.Date(2026, 12, 4, 8, 0, 0, 0, loc), CurfewEndTimeForError(negPrefix, dawnNow))

	// 对抗用例 2：中间含较长修饰语（超出 8 字符）的可调用时段不得跌入黑名单终点 18:00
	longMid := newTextError("当前分组本时段不可调用，可调用时段（北京时间每日）为：09:00~18:00", http.StatusForbidden)
	assert.True(t, IsCurfewError(longMid))
	assert.Equal(t, time.Date(2026, 12, 4, 9, 0, 0, 0, loc), CurfewEndTimeForError(longMid, nightNow))

	// 对抗用例 3：“开放时段 09:00~18:00” 取开放起始时刻 09:00
	openWindow := newTextError("当前分组本时段不可调用，开放时段 09:00~18:00", http.StatusForbidden)
	assert.True(t, IsCurfewError(openWindow))
	assert.Equal(t, time.Date(2026, 12, 4, 9, 0, 0, 0, loc), CurfewEndTimeForError(openWindow, nightNow))

	// 对抗用例 4：同时出现 system_curfew 与可调用时段时，以正向允许窗口起点 09:00 为准
	both := newTextError("system_curfew: 当前分组本时段不可调用，可调用时段为：09:00~18:00", http.StatusForbidden)
	assert.True(t, IsCurfewError(both))
	assert.Equal(t, time.Date(2026, 12, 4, 9, 0, 0, 0, loc), CurfewEndTimeForError(both, nightNow))

	// 对抗用例 5：仅有“本时段不可调用”且附带未知语义区间时，回落早 8 点，绝不可取停业终点 18:00
	ambiguous := newTextError("当前分组本时段不可调用，仅限 09:00~18:00 使用", http.StatusForbidden)
	assert.True(t, IsCurfewError(ambiguous))
	assert.Equal(t, time.Date(2026, 12, 4, 8, 0, 0, 0, loc), CurfewEndTimeForError(ambiguous, nightNow))
}

// TestRoutingExhaustedNoChannelCurrentlyAvailableAndGetChannelFailed 覆盖 #279 与 #248 生产误判：
// 上游中转站常把路由池无可用渠道包装成 HTTP 403 + code=insufficient_user_quota ("no channel is currently available")
// 或 HTTP 500 + code=get_channel_failed ("可用渠道不存在")。前者若不先让位于 IsRoutingExhaustedError，
// 会被误认成渠道欠费并攒够 3/3 佐证把渠道整条摘掉。
func TestRoutingExhaustedNoChannelCurrentlyAvailableAndGetChannelFailed(t *testing.T) {
	ch279 := types.WithOpenAIError(types.OpenAIError{
		Code:    "insufficient_user_quota",
		Message: "no channel is currently available",
	}, http.StatusForbidden)
	assert.True(t, IsRoutingExhaustedError(ch279), "#279 路由池无可用渠道必须识别为 RoutingExhausted")
	assert.False(t, IsUpstreamQuotaError(ch279), "#279 即使带 code=insufficient_user_quota 也绝不能判成渠道欠费")
	assert.False(t, IsUpstreamPermissionError(ch279), "#279 路由池无可用渠道不得归入渠道权限错误")
	assert.True(t, IsUpstreamRelayError(ch279), "#279 路由池无可用渠道应统一归入上游中继瞬时故障")
	assert.False(t, IsUpstreamModelUnavailableError(ch279))

	ch248 := types.WithOpenAIError(types.OpenAIError{
		Code:    "get_channel_failed",
		Message: "分组 free 下模型 z-ai/glm-5.3-flash 的可用渠道不存在（retry）",
	}, http.StatusInternalServerError)
	assert.True(t, IsRoutingExhaustedError(ch248), "#248 get_channel_failed 必须识别为 RoutingExhausted")
	assert.False(t, IsUpstreamQuotaError(ch248))
	assert.False(t, IsUpstreamPermissionError(ch248))
	assert.True(t, IsUpstreamRelayError(ch248))

	ch248BadReq := types.WithOpenAIError(types.OpenAIError{
		Code:    "get_channel_failed",
		Message: "可用渠道不存在",
	}, http.StatusBadRequest)
	assert.True(t, IsRoutingExhaustedError(ch248BadReq), "#248 400 + get_channel_failed 也必须识别为 RoutingExhausted")
	assert.False(t, IsUpstreamPermissionError(ch248BadReq))
	assert.True(t, IsUpstreamRelayError(ch248BadReq), "#248 400 无 bad response status code 包装时仍需归入上游中继故障以触发重试")

	// 反向守卫：真实余额不足不得被放过
	realQuotaErr := types.WithOpenAIError(types.OpenAIError{
		Code:    "insufficient_user_quota",
		Message: "Not enough quota to pre-consume for this request: ¥0.012400 remaining, ¥0.107184 required",
	}, http.StatusForbidden)
	assert.False(t, IsRoutingExhaustedError(realQuotaErr))
	assert.True(t, IsUpstreamQuotaError(realQuotaErr))
}

// TestZCodeBalanceDepletionAndPlanExclusionProduction 覆盖 #385 / #389 线上实测：
//   - HTTP 429 + type=rate_limit_error + "ZCode: Your Start Plan balance is insufficient..." / "Start Plan 余额不足..."
//   - 前置 SSE 错误帧（StreamBrokenError）包装的 [1113][余额不足或无可用资源包] / [1113][Insufficient balance or no resource package]
//   - 并发混排守卫："余额不足或并发已满" 仍归 RateLimit
//   - Start Plan 模型不在套餐内（"ZCode's Start Plan on this account serves glm-5.4; GLM-5.3-Flash is not among them"）
//     归为模型级临时禁用（IsUpstreamGatewayModelDisabled + IsUpstreamModelUnavailableError），不得触发整渠道不可逆禁用。
func TestZCodeBalanceDepletionAndPlanExclusionProduction(t *testing.T) {
	ch385Http429 := types.WithOpenAIError(types.OpenAIError{
		Type:    "rate_limit_error",
		Message: "ZCode: Your Start Plan balance is insufficient. Switch to another model or subscribe to a Coding Plan to continue.",
	}, http.StatusTooManyRequests)
	assert.True(t, IsUpstreamQuotaError(ch385Http429), "#385 429 余额不足必须归 Quota")
	assert.False(t, IsUpstreamRateLimitError(ch385Http429), "#385 429 余额不足不得被泛化 type=rate_limit_error 降级为 30s 限流")

	ch389Http429 := types.WithOpenAIError(types.OpenAIError{
		Type:    "rate_limit_error",
		Message: "ZCode: Start Plan 余额不足，可切换到其他模型或订阅 Coding Plan 后继续使用。",
	}, http.StatusTooManyRequests)
	assert.True(t, IsUpstreamQuotaError(ch389Http429), "#389 429 中文余额不足必须归 Quota")
	assert.False(t, IsUpstreamRateLimitError(ch389Http429))

	sseCN := types.NewErrorWithStatusCode(&StreamBrokenError{
		ChannelID: 385,
		Reason:    "upstream_error_frame",
		Err:       errors.New(`{"error":{"message":"ZCode: [1113][余额不足或无可用资源包,请充值。][20261204231504] (429: you can retry your request)","type":"api_error"}}`),
	}, types.ErrorCodeBadResponseBody, http.StatusBadGateway)
	assert.True(t, IsUpstreamQuotaError(sseCN), "SSE 错误帧携带 [1113][余额不足或无可用资源包] 必须归 Quota")
	assert.False(t, IsUpstreamRateLimitError(sseCN))

	sseEN := types.NewErrorWithStatusCode(&StreamBrokenError{
		ChannelID: 389,
		Reason:    "upstream_error_frame",
		Err:       errors.New(`{"error":{"message":"ZCode: [1113][Insufficient balance or no resource package. Please recharge.][20261204220323] (429: you can retry your request)","type":"api_error"}}`),
	}, types.ErrorCodeBadResponseBody, http.StatusBadGateway)
	assert.True(t, IsUpstreamQuotaError(sseEN), "SSE 错误帧携带 Insufficient balance or no resource package 必须归 Quota")
	assert.False(t, IsUpstreamRateLimitError(sseEN))

	mixedConc := types.WithOpenAIError(types.OpenAIError{
		Type:    "rate_limit_error",
		Message: "当前余额不足或并发已满（2/2），请稍后重试",
	}, http.StatusTooManyRequests)
	assert.False(t, IsUpstreamQuotaError(mixedConc), "含并发已满的混合文案不得误升级为长冷却 Quota")
	assert.True(t, IsUpstreamRateLimitError(mixedConc))

	planExcludedHTTP := newTextError("ZCode: ZCode's Start Plan on this account serves glm-5.4; GLM-5.3-Flash is not among them and would spend none of its free quota.", http.StatusBadRequest)
	assert.True(t, IsUpstreamGatewayModelDisabled(planExcludedHTTP))
	assert.True(t, IsUpstreamModelUnavailableError(planExcludedHTTP))

	planExcludedSSE := types.NewErrorWithStatusCode(&StreamBrokenError{
		ChannelID: 385,
		Reason:    "upstream_error_frame",
		Err:       errors.New(`{"error":{"message":"ZCode: ZCode's Start Plan on this account serves glm-5.4; GLM-5.3-Flash is not among them","type":"api_error"}}`),
	}, types.ErrorCodeBadResponseBody, http.StatusBadGateway)
	assert.True(t, IsUpstreamGatewayModelDisabled(planExcludedSSE))
	assert.True(t, IsUpstreamModelUnavailableError(planExcludedSSE))
}

// TestModelOffCoarena_Issue401 钉住 #401 coarena.ai 的上游关停报文。
//
// 生产实测（2026-12-05）：HTTP 400 + 结构化 code `model_off`，报文
// "MiniMax M3.1 Flash (minimax-m3-1-flash) is turned off on the Coarena Model
// API right now. Pick another model ... or try again later."。旧分类器全漏，
// 400 落在 status_not_retryable 直接打给客户端；同期同一模型在 #330 持续成功。
// 措辞含 "try again later"，故归入「上游网关模型禁用」：换渠道重试 + 模型级
// 冷却，绝不整渠道不可逆自动禁用（自动禁用守卫已显式排除该判据）。
func TestModelOffCoarena_Issue401(t *testing.T) {
	const message = "MiniMax M3.1 Flash (minimax-m3-1-flash) is turned off on the Coarena Model API right now. Pick another model (GET /api/v1/models lists the ones that are on), or try again later."
	cases := []*types.NewAPIError{
		// 纯文本形态（newTextError 用 ErrorCodeBadResponseBody）。
		newTextError(message, http.StatusBadRequest),
		// 结构化 code 形态：上游 OpenAI 兼容 body 的 code=model_off。
		types.WithOpenAIError(types.OpenAIError{
			Message: message,
			Code:    "model_off",
		}, http.StatusBadRequest),
	}
	for i, err := range cases {
		assert.True(t, IsUpstreamGatewayModelDisabled(err), "case %d 应判为上游网关模型禁用", i)
		assert.True(t, IsUpstreamRelayError(err), "case %d 应触发换渠道重试", i)
		assert.True(t, IsUpstreamModelUnavailableError(err), "case %d 应走 model_unavailable_retry", i)
	}

	// 普通 400 / 无关 "turn off" 措辞不得误伤。
	assert.False(t, IsUpstreamGatewayModelDisabled(newTextError("Invalid API key provided", http.StatusBadRequest)))
	assert.False(t, IsUpstreamGatewayModelDisabled(newTextError("Please turn off reasoning mode", http.StatusBadRequest)))
}

// TestContextWindowExceeded_Issue90 钉住 #90 (cpa-mulink) 收到 128k 超上下文窗 400 时，
// 允许换更大窗口渠道重试，但绝不能命中 IsUpstreamRelayError 误熔断主力渠道。
func TestContextWindowExceeded_Issue90(t *testing.T) {
	ch90Err := types.WithOpenAIError(types.OpenAIError{
		Type:    "new_api_error",
		Code:    "context_window_exceeded",
		Message: "The input exceeds the model's context window: DeepSeek-V4.1-Flash: 164221 > 128000 (includes upstream context baseline)",
	}, http.StatusBadRequest)
	assert.True(t, IsUpstreamContextWindowExceededError(ch90Err))
	assert.False(t, IsUpstreamRelayError(ch90Err), "#90 超上下文窗不得触发 IsUpstreamRelayError 熔断")
	assert.False(t, IsUpstreamQuotaError(ch90Err))
	assert.False(t, IsUpstreamModelUnavailableError(ch90Err))

	// 状态码守卫：403/500 即使偶然携带相似文本也不应误判为 400 超窗
	assert.False(t, IsUpstreamContextWindowExceededError(types.WithOpenAIError(types.OpenAIError{
		Type:    "new_api_error",
		Code:    "context_window_exceeded",
		Message: "The input exceeds the model's context window",
	}, http.StatusInternalServerError)))
}

// TestProductionFixes_20261213 覆盖 2026-12-13 全站断流日志复盘沉淀的四项分类根修：
//   - #65/#125: HTTP 400 code=9 ResourcePoolNoMatchingBinding
//   - #515/#516: HTTP 400 code=invalid_request "The request contains an unsupported or invalid field"
//   - #525: HTTP 402 "insufficient credit"
//   - #154: "重试渠道均失败（共 3 次尝试）: Unknown parameter: 'enable_thinking'." 包装文案
func TestProductionFixes_20261213(t *testing.T) {
	t.Run("#65/#125 ResourcePoolNoMatchingBinding", func(t *testing.T) {
		err := types.WithOpenAIError(types.OpenAIError{
			Code:    "9",
			Message: "ResourcePoolNoMatchingBinding",
		}, http.StatusBadRequest)
		assert.True(t, IsUpstreamGatewayModelDisabled(err))
		assert.True(t, IsUpstreamModelUnavailableError(err))
		assert.True(t, IsUpstreamRelayError(err))
		assert.False(t, IsUpstreamQuotaError(err))
		param, ok := IsParamNotSupportedError(err)
		assert.False(t, ok, "got unexpected param %q", param)
	})

	t.Run("#515/#516 opaque unsupported or invalid field", func(t *testing.T) {
		opaque400 := types.WithOpenAIError(types.OpenAIError{
			Code:    "invalid_request",
			Message: "The request contains an unsupported or invalid field",
		}, http.StatusBadRequest)
		assert.True(t, IsUpstreamOpaqueUnsupportedFieldError(opaque400))
		param, ok := IsParamNotSupportedError(opaque400)
		assert.False(t, ok, "未点名字段不应进入参数裁剪学习，got %q", param)

		// 非 400 不命中
		opaque500 := types.WithOpenAIError(types.OpenAIError{
			Code:    "invalid_request",
			Message: "The request contains an unsupported or invalid field",
		}, http.StatusInternalServerError)
		assert.False(t, IsUpstreamOpaqueUnsupportedFieldError(opaque500))

		// 明确点名字段的 400 仍由 paramstrip 接管，不进 opaque 分支
		namedParam := newTextError("invalid parameter: temperature", http.StatusBadRequest)
		assert.False(t, IsUpstreamOpaqueUnsupportedFieldError(namedParam))
		p, pok := IsParamNotSupportedError(namedParam)
		assert.True(t, pok)
		assert.Equal(t, "temperature", p)
	})

	t.Run("#525 402 insufficient credit", func(t *testing.T) {
		err := newTextError("insufficient credit", http.StatusPaymentRequired)
		assert.True(t, IsUpstreamQuotaError(err))
		assert.False(t, IsUpstreamRateLimitError(err))

		// 混入明确限流信号时仍优先走 RateLimit（不按长期欠费熔断）
		rateMixed := newTextError("Rate limit exceeded: rpm limit on insufficient credit", http.StatusTooManyRequests)
		assert.False(t, IsUpstreamQuotaError(rateMixed))
		assert.True(t, IsUpstreamRateLimitError(rateMixed))
	})

	t.Run("#154 upstream retry summary wrapper must not learn param", func(t *testing.T) {
		for _, wrapped := range []*types.NewAPIError{
			types.WithOpenAIError(types.OpenAIError{
				Code:    "get_channel_failed",
				Message: "重试渠道均失败（共 3 次尝试）: Unknown parameter: 'enable_thinking'. (request id: abc)",
			}, http.StatusBadRequest),
			newTextError("重试渠道均失败（共 3 次尝试）: Unknown parameter: 'enable_thinking'.", http.StatusServiceUnavailable),
			newTextError("All retry channels failed (3 attempts): Unknown parameter: 'enable_thinking'.", http.StatusBadRequest),
		} {
			p, ok := IsParamNotSupportedError(wrapped)
			assert.False(t, ok, "上游重试汇总包装不得误学为参数裁剪，got %q", p)
			assert.True(t, IsRoutingExhaustedError(wrapped))
			assert.True(t, IsUpstreamRelayError(wrapped))
		}

		// 反向守卫：直连上游报出的 Unknown parameter 仍正常学习裁剪
		direct := newTextError("Unknown parameter: 'enable_thinking'.", http.StatusBadRequest)
		p, ok := IsParamNotSupportedError(direct)
		assert.True(t, ok)
		assert.Equal(t, "enable_thinking", p)
	})
}

func TestProductionFixes_20261213_Round2(t *testing.T) {
	t.Run("#36 402 no credits and generic 402 quota vs #440 subscription/429 rate-limit guards", func(t *testing.T) {
		noCredits := newTextError("Hi! You don't have any credits yet. Buy credits or choose a plan to get started at https://example.com", http.StatusPaymentRequired)
		assert.True(t, IsUpstreamQuotaError(noCredits))
		assert.False(t, IsUpstreamRateLimitError(noCredits))

		generic402 := newTextError("Payment required to access this endpoint.", http.StatusPaymentRequired)
		assert.True(t, IsUpstreamQuotaError(generic402))
		assert.False(t, IsUpstreamRateLimitError(generic402))

		// #440 订阅失效型 402 仍归属 IsUpstreamSubscriptionInvalidError，不得被 402 额度兜底吞掉
		noSub402 := newTextError("Your organization has no active subscription. Choose a plan to send requests, or contact support.", http.StatusPaymentRequired)
		assert.True(t, IsUpstreamSubscriptionInvalidError(noSub402))
		assert.False(t, IsUpstreamQuotaError(noSub402))

		// 含 rpm 瞬时限流信号的 402 仍优先走限流
		rate402 := newTextError("Rate limit exceeded: 10 rpm allowed", http.StatusPaymentRequired)
		assert.False(t, IsUpstreamQuotaError(rate402))
		assert.True(t, IsUpstreamRateLimitError(rate402))
	})

	t.Run("#318 no_healthy_account and #11 all_channels_disabled route as RoutingExhausted", func(t *testing.T) {
		cases := []*types.NewAPIError{
			types.WithOpenAIError(types.OpenAIError{
				Code:    "no_healthy_account",
				Message: "all accounts are temporarily unavailable, please retry later",
			}, http.StatusServiceUnavailable),
			types.WithOpenAIError(types.OpenAIError{
				Code:    "all_channels_disabled",
				Message: `Model "evomap-deepseek-v4-flash" is temporarily unroutable (all_channels_disabled); please retry shortly.`,
			}, http.StatusConflict),
		}
		for _, err := range cases {
			assert.True(t, IsRoutingExhaustedError(err))
			assert.True(t, IsUpstreamRelayError(err))
			assert.False(t, IsUpstreamQuotaError(err))
			assert.False(t, IsUpstreamPermissionError(err))
		}
	})

	t.Run("#90 context_window_exceeded with requested max_tokens footer is not hijacked by MaxTokensTooLarge", func(t *testing.T) {
		ch90Full := types.WithOpenAIError(types.OpenAIError{
			Code:    "context_window_exceeded",
			Message: "The input exceeds the model's context window: DeepSeek-V4.1-Flash: 135202 > 128000 (includes upstream context baseline) (requested max_tokens 20000, not counted)",
		}, http.StatusBadRequest)
		assert.True(t, IsUpstreamContextWindowExceededError(ch90Full))
		assert.False(t, IsUpstreamMaxTokensTooLarge(ch90Full))
	})
}

func TestProductionFixes_20261213_Round3(t *testing.T) {
	t.Run("#154 retry summary wrapper must not learn max_completion_tokens or match MaxTokensTooLarge", func(t *testing.T) {
		for _, wrapped := range []*types.NewAPIError{
			newTextError("重试渠道均失败（共 3 次尝试）: max_completion_tokens is too large: 65536. This model supports at most 4096 completion tokens.", http.StatusBadRequest),
			newTextError("重试渠道均失败（共 3 次尝试）: max_completion_tokens is too large: 65536. This model supports at most 4096 completion tokens.", http.StatusServiceUnavailable),
			newTextError("All retry channels failed (3 attempts): max_tokens must be <= 4096", http.StatusBadRequest),
		} {
			limit, ok := ParseMaxCompletionTokensLimit(wrapped)
			assert.False(t, ok, "wrapped retry summary must not learn max_tokens limit, got %d", limit)
			assert.Zero(t, limit)
			assert.False(t, IsUpstreamMaxTokensTooLarge(wrapped))
			assert.True(t, IsRoutingExhaustedError(wrapped))
			assert.True(t, IsUpstreamRelayError(wrapped))
		}

		direct := newTextError("max_completion_tokens is too large: 65536. This model supports at most 4096 completion tokens.", http.StatusBadRequest)
		limit, ok := ParseMaxCompletionTokensLimit(direct)
		assert.True(t, ok)
		assert.Equal(t, uint(4096), limit)
	})

	t.Run("#154 retry summary wrapper must not classify inner model-unavailable text as ModelUnavailable", func(t *testing.T) {
		for _, wrapped := range []*types.NewAPIError{
			newTextError("重试渠道均失败（共 3 次尝试）: model not found", http.StatusBadRequest),
			newTextError("重试渠道均失败（共 3 次尝试）: 模型不存在", http.StatusNotFound),
			newTextError("All retry channels failed (3 attempts): model is disabled on this gateway", http.StatusBadRequest),
		} {
			assert.False(t, IsUpstreamModelUnavailableError(wrapped))
			assert.True(t, IsRoutingExhaustedError(wrapped))
			assert.True(t, IsUpstreamRelayError(wrapped))
		}
	})
}

func TestProductionFixes_20261216_GatewayHardening(t *testing.T) {
	t.Run("#86 upstream response_format capability mismatch classifies cleanly without paramstrip or BreakerRelay", func(t *testing.T) {
		positives := []*types.NewAPIError{
			types.WithOpenAIError(types.OpenAIError{
				Code:    "bad_request",
				Type:    "new_api_error",
				Message: "站点用户 API 目前仅支持 response_format=url",
			}, http.StatusBadRequest),
			newTextError("This endpoint only supports response_format=url", http.StatusUnprocessableEntity),
			newTextError("response_format must be url for this channel", http.StatusBadRequest),
			newTextError("b64_json is not supported on this channel", http.StatusBadRequest),
			newTextError("当前渠道不支持 response_format=b64_json", http.StatusBadRequest),
			// 上游包成 upstream error 时也不得被 IsUpstreamRelayError 抢占成渠道故障
			newTextError("upstream error: 站点用户 API 目前仅支持 response_format=url", http.StatusBadRequest),
		}
		for _, err := range positives {
			assert.True(t, IsUpstreamUnsupportedResponseFormatError(err), "expected positive match for %q", err.Error())
			p, ok := IsParamNotSupportedError(err)
			assert.False(t, ok, "must not learn param strip for %q, got %q", err.Error(), p)
			assert.False(t, IsUpstreamRelayError(err), "must not trip BreakerRelay for %q", err.Error())
		}

		negatives := []*types.NewAPIError{
			newTextError("response_format must be url or b64_json", http.StatusBadRequest),
			newTextError("Invalid response_format: allowed values are b64_json or url", http.StatusBadRequest),
			newTextError("站点用户 API 目前仅支持 response_format=url", http.StatusUnauthorized),
			newTextError("站点用户 API 目前仅支持 response_format=url", http.StatusForbidden),
			newTextError("站点用户 API 目前仅支持 response_format=url", http.StatusInternalServerError),
			newTextError("重试渠道均失败（共 2 次尝试）: 站点用户 API 目前仅支持 response_format=url", http.StatusBadRequest),
		}
		for _, err := range negatives {
			assert.False(t, IsUpstreamUnsupportedResponseFormatError(err), "expected negative match for %q", err.Error())
		}
	})

	t.Run("#343 upstream wrapped 5xx transport errors classify as TransportError + UpstreamRelayError", func(t *testing.T) {
		positives := []*types.NewAPIError{
			types.WithOpenAIError(types.OpenAIError{
				Code:    "internal_server_error",
				Type:    "api_error",
				Message: `Post "https://cli-chat-proxy.grok.com/v1/responses": EOF`,
			}, http.StatusInternalServerError),
			newTextError(`Post "https://upstream.example.com/v1/chat": dial tcp 10.0.0.1:443: i/o timeout`, http.StatusBadGateway),
			newTextError("read tcp 127.0.0.1:1234->10.0.0.2:443: connection reset by peer", http.StatusInternalServerError),
			types.NewError(errors.New("upstream error: do request failed"), types.ErrorCodeDoRequestFailed),
		}
		for _, err := range positives {
			assert.True(t, IsUpstreamTransportError(err), "expected IsUpstreamTransportError for %q", err.Error())
			assert.True(t, IsUpstreamRelayError(err), "expected IsUpstreamRelayError for %q", err.Error())
		}

		// Negative guards
		negatives := []*types.NewAPIError{
			// 4xx 请求正文提及 EOF 不得命中
			newTextError(`invalid json near "Post \"https://example.com\": EOF"`, http.StatusBadRequest),
			// 普通 500 internal server error 不得命中（保持原有状态码测试契约）
			newTextError("internal server error", http.StatusInternalServerError),
			// 前置代理拨号失败必须继续走 ProxyDial 豁免，不得被 TransportError/RelayError 接管
			types.NewError(&ProxyDialError{ChannelID: 12, ProxyHost: "127.0.0.1:9101"}, types.ErrorCodeDoRequestFailed),
		}
		for _, err := range negatives {
			assert.False(t, IsUpstreamTransportError(err), "expected negative IsUpstreamTransportError for %q", err.Error())
			assert.False(t, IsUpstreamRelayError(err), "expected negative IsUpstreamRelayError for %q", err.Error())
		}
	})
}
