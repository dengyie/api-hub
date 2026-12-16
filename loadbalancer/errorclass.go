package loadbalancer

// errorclass.go 承担熔断链路的**错误分类**职责：把一次上游失败判定为
// 哪一类失效（额度耗尽 / 权限受限 / 模型不存在 / 限流 / 中继代理故障 /
// 宵禁 / EOL……），以及这次失效该熔多大范围（BreakerScope）。
//
// 它从 paramstrip.go 拆出（2026-10 review P3）：paramstrip 本名只该有参数
// 裁剪，而分类器是熔断最敏感的部分，混在 950 行的裁剪文件里既难检索也难
// 评审。分类器的调用方有三处，口径必须一致：
//  1. DecideRelayRetry（service/relay_error.go）—— 这类错误要不要换渠道重试；
//  2. controller/relay.go 的熔断分支 —— 熔多大范围、走哪种冷却；
//  3. classifyAutoDisable（service/channel.go）—— 该不该不可逆地禁用。
// 新增分类时三处都要过一遍，classifyAutoDisable 的默认是「收录」，所以
// 新分类若不该触发自动禁用，必须在那里显式排除（TTFT 的教训）。

import (
	"encoding/json"
	"fmt"
	"net/http"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/dengyie/apihub/relaykit/types"
)

// rateLimitUnitRe 匹配作为独立词出现的限流计量单位（rpm/tpm）。
// 词边界替代裸子串：报文里的 request id / base64 片段可能碰巧含这几个
// 字母，裸子串会把无关错误误判成限流。
var rateLimitUnitRe = regexp.MustCompile(`\b(?:rpm|tpm)\b`)

var (
	callableKeywordRe = regexp.MustCompile(`(?:可调用时段|开放时段|可用时段)[^0-9]{0,24}(\d{1,2}):(\d{2})\s*[~～\-至到]\s*(\d{1,2}):(\d{2})`)
	blackoutWindowRe  = regexp.MustCompile(`(?:不可调用时段|非可调用时段|禁止调用时段|禁用时段|限制时段|宵禁时段|宵禁|system_curfew)[^0-9]{0,24}(\d{1,2}):(\d{2})\s*[~～\-至到]\s*(\d{1,2}):(\d{2})`)
	curfewRangeRe     = regexp.MustCompile(`(\d{1,2}):(\d{2})\s*[~～\-至到]\s*(\d{1,2}):(\d{2})`)
)

// IsCurfewMessage 判断错误文本是否属于按营业/宵禁时段限流的服务不可用提示。
func IsCurfewMessage(msg string) bool {
	return strings.Contains(msg, "system_curfew") ||
		strings.Contains(msg, "宵禁") ||
		strings.Contains(msg, "本时段不可调用") ||
		strings.Contains(msg, "可调用时段")
}

// IsCurfewError 判断是否为"宵禁/时段限制"类 403 错误（如 00:00-8:00 宵禁或 09:00~18:00 可调用时段）。
// 这类渠道需要定时熔断到下次开放时刻，而不是常规的几分钟冷却或不可逆自动禁用。
func IsCurfewError(err *types.NewAPIError) bool {
	if err == nil || err.StatusCode != http.StatusForbidden {
		return false
	}
	return IsCurfewMessage(err.Error())
}

// IsEOLError 判断是否为模型已下线 (End of Life) 或永久不可用错误（410 Gone 等）。
// 这类错误表示该渠道上的该模型已永久退役，应立即熔断该渠道并避免向下游客户端直接透传 410。
func IsEOLError(err *types.NewAPIError) bool {
	if err == nil {
		return false
	}
	if err.StatusCode == 410 {
		return true
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "end of life") ||
		strings.Contains(msg, "no longer available") ||
		strings.Contains(msg, "has reached its end of life")
}

func parseClockPair(hourStr, minStr string) (int, int, bool) {
	h, err := strconv.Atoi(hourStr)
	if err != nil {
		return 0, 0, false
	}
	m, err := strconv.Atoi(minStr)
	if err != nil {
		return 0, 0, false
	}
	if h == 24 && m == 0 {
		return 0, 0, true
	}
	if h < 0 || h > 23 || m < 0 || m > 59 {
		return 0, 0, false
	}
	return h, m, true
}

func shanghaiLocation() *time.Location {
	loc, _ := time.LoadLocation("Asia/Shanghai")
	if loc == nil {
		loc = time.FixedZone("CST", 8*3600)
	}
	return loc
}

func nextShanghaiClockTime(now time.Time, hour, minute int) time.Time {
	loc := shanghaiLocation()
	nowShanghai := now.In(loc)
	target := time.Date(nowShanghai.Year(), nowShanghai.Month(), nowShanghai.Day(), hour, minute, 0, 0, loc)
	if nowShanghai.Before(target) {
		return target
	}
	// 刚过开放时刻 5 分钟内仍被上游拒收（时钟微小偏差），短避让 2 分钟，避免误睡 24 小时。
	if nowShanghai.Before(target.Add(5 * time.Minute)) {
		return now.In(loc).Add(2 * time.Minute)
	}
	return target.Add(24 * time.Hour)
}

// CurfewEndTime 计算默认宵禁结束时间（上海时间早 8 点）。
// 如果现在已过早 8 点，返回次日早 8 点。
func CurfewEndTime(now time.Time) time.Time {
	loc := shanghaiLocation()
	nowShanghai := now.In(loc)
	end := time.Date(nowShanghai.Year(), nowShanghai.Month(), nowShanghai.Day(), 8, 0, 0, 0, loc)
	if !nowShanghai.Before(end) {
		end = end.Add(24 * time.Hour)
	}
	return end
}

func parseCurfewWakeClock(msg string) (int, int, bool) {
	// 1. 正向允许窗口优先（可调用/开放/可用时段），跳过被“不/非”否定的前缀（如“不可调用时段”）。
	for _, idx := range callableKeywordRe.FindAllStringSubmatchIndex(msg, -1) {
		if idx[0] > 0 {
			prevRune, _ := utf8.DecodeLastRuneInString(msg[:idx[0]])
			if prevRune == '不' || prevRune == '非' {
				continue
			}
		}
		if h, min, ok := parseClockPair(msg[idx[2]:idx[3]], msg[idx[4]:idx[5]]); ok {
			return h, min, true
		}
	}
	// 2. 显式黑名单/宵禁窗口，取禁止结束时刻。
	if m := blackoutWindowRe.FindStringSubmatch(msg); len(m) == 5 {
		if h, min, ok := parseClockPair(m[3], m[4]); ok {
			return h, min, true
		}
	}
	// 3. 前置区间型宵禁兜底（如“00:00-8:00 宵禁”），仅在明确宵禁/不可调用时段语境下取终点；
	// 仅含“本时段不可调用”但区间语义不明时不得盲目取终点，交由调用方回落早 8 点。
	if strings.Contains(msg, "宵禁") || strings.Contains(msg, "system_curfew") || strings.Contains(msg, "不可调用时段") {
		if m := curfewRangeRe.FindStringSubmatch(msg); len(m) == 5 {
			if h, min, ok := parseClockPair(m[3], m[4]); ok {
				return h, min, true
			}
		}
	}
	return 0, 0, false
}

// CurfewEndTimeForError 结合上游报文动态解析下次恢复时刻：
// 1. 若含正向允许窗口（可调用时段/开放时段/可用时段 XX:XX~YY:YY），取起始时刻 XX:XX 作为下次开放时刻；
// 2. 若含显式黑名单/宵禁区间（不可调用时段/宵禁/system_curfew XX:XX-YY:YY），取结束时刻 YY:YY；
// 3. 均未命中、区间语义不明或时间非法时回落到默认 CurfewEndTime（早 8 点）。
func CurfewEndTimeForError(err *types.NewAPIError, now time.Time) time.Time {
	if err != nil {
		if h, min, ok := parseCurfewWakeClock(err.Error()); ok {
			return nextShanghaiClockTime(now, h, min)
		}
	}
	return CurfewEndTime(now)
}

// hasSubMinuteOrConcurrencySignal 识别属于瞬时秒/分钟级频次或并发槽位限制的措辞，
// 这类错误即使附带 quota 字眼也会在几秒至数十秒内自愈，不得升级为长周期配额冷却。
func hasSubMinuteOrConcurrencySignal(msg string) bool {
	return strings.Contains(msg, "并发请求数限制") ||
		strings.Contains(msg, "最多同时处理") ||
		strings.Contains(msg, "请求数限制") ||
		strings.Contains(msg, "总请求数限制") ||
		rateLimitUnitRe.MatchString(msg) ||
		strings.Contains(msg, "超额临时冻结") ||
		// 渠道 #377 生产实测：503 "当前并发已满（合法性 2/2），请稍后重试"。
		// 这是**并发槽位瞬时打满**，与账号额度无关，几秒内即自愈。
		strings.Contains(msg, "并发已满") ||
		strings.Contains(msg, "并发数已满") ||
		strings.Contains(msg, "concurrency limit") ||
		strings.Contains(msg, "concurrent request limit") ||
		strings.Contains(msg, "too many concurrent")
}

// hasExplicitPeriodicOrDepletedQuotaMessage 识别明确的日/免费池配额耗尽与零余额文案。
// 生产中 #42 / #95 常返回 HTTP 429 并附带泛化的 type="rate_limit_error"、
// code="rate_limit_exceeded" 或页脚 "rate limits and quota may be adjusted"，
// 若不优先识别会被当成 15s~30s 限流反复唤醒烧光重试预算。
// 注意：保留 #394 的 "shared daily limit" 由外层 SelfHealingQuotaCooldownSeconds / 429 路径处理。
func hasExplicitPeriodicOrDepletedQuotaMessage(msg string) bool {
	return strings.Contains(msg, "daily usage limit exceeded") ||
		strings.Contains(msg, "free usage limit reached") ||
		strings.Contains(msg, "free_daily_limit_exceeded") ||
		strings.Contains(msg, "exceeded your current quota for the day") ||
		strings.Contains(msg, "只剩 0 额度") ||
		strings.Contains(msg, "只剩0额度") ||
		strings.Contains(msg, "今日可用额度不足") ||
		strings.Contains(msg, "额度已用尽") ||
		strings.Contains(msg, "已达到周期限制") ||
		strings.Contains(msg, "balance is insufficient") ||
		strings.Contains(msg, "insufficient balance") ||
		strings.Contains(msg, "余额不足") ||
		strings.Contains(msg, "无可用资源包") ||
		strings.Contains(msg, "no resource package")
}

// hasExplicitRateLimitSignal 识别报文中是否包含明确的瞬时限流信号（如 TPM/RPM、并发限制、频次限制等）。
// 很多聚合中继站（如 CPA/One-API）在包装上游 429 时，会将 code 错配或泛化为 "insufficient_quota"。
// 若报文内容明确说明是 TPM/RPM 或频次限流，绝不能按永久额度耗尽处理。
func hasExplicitRateLimitSignal(err *types.NewAPIError) bool {
	if err == nil {
		return false
	}
	msg := strings.ToLower(err.Error())
	if hasSubMinuteOrConcurrencySignal(msg) ||
		strings.Contains(msg, "rate limit") ||
		strings.Contains(msg, "rate_limit") ||
		strings.Contains(msg, "too many requests") {
		return true
	}
	if code, typeStr, message, ok := openAIErrorFields(err.RelayError); ok {
		if typeStr == "rate_limit_error" || typeStr == "requests" || typeStr == "tokens" ||
			typeStr == "requests_per_minute" || typeStr == "tokens_per_minute" ||
			code == "rate_limit_exceeded" ||
			rateLimitUnitRe.MatchString(message) ||
			strings.Contains(message, "rate limit") ||
			strings.Contains(message, "rate_limit") ||
			strings.Contains(message, "too many requests") {
			return true
		}
	}
	if typeStr, message, ok := claudeErrorFields(err.RelayError); ok {
		if typeStr == "rate_limit_error" ||
			rateLimitUnitRe.MatchString(message) ||
			strings.Contains(message, "rate limit") ||
			strings.Contains(message, "rate_limit") ||
			strings.Contains(message, "too many requests") {
			return true
		}
	}
	return false
}

// IsUpstreamQuotaError 判断是否为上游中继站或渠道自身的额度耗尽/欠费错误（通常返回 400/402/403/429）。
// 很多聚合中继站（如 One-API、New-API 等）在上游额度不足时会返回 400 且附带 "credit insufficient balance"
// 或 "insufficient_user_quota"，这属于渠道侧可用性故障而非客户端 Bad Request，应触发换渠道重试与熔断。
func IsUpstreamQuotaError(err *types.NewAPIError) bool {
	if err == nil {
		return false
	}
	// 上游中转站常将路由池无可用渠道包装为 HTTP 403 + code=insufficient_user_quota
	// （如 #279 "no channel is currently available"），必须先于额度关键词/错误码判据让位。
	if IsRoutingExhaustedError(err) {
		return false
	}
	msg := strings.ToLower(err.Error())
	if !hasSubMinuteOrConcurrencySignal(msg) && hasExplicitPeriodicOrDepletedQuotaMessage(msg) {
		return true
	}
	// 如果上游错误明确包含 TPM/RPM 限流、并发超限或频次超限等瞬时限流信号，
	// 即使带有 quota 字眼或 code 为 "insufficient_quota"（常见于 CPA/One-API 聚合站包装 429 时的通用 code 错配），
	// 也必须归为限流而非额度耗尽（限流仅需短冷却 30s 且会自动恢复，额度耗尽则会长时间熔断 1800s 甚至误导客户端判定为用户账户欠费）。
	if hasExplicitRateLimitSignal(err) {
		return false
	}
	if err.StatusCode == http.StatusPaymentRequired && !IsUpstreamSubscriptionInvalidError(err) {
		return true
	}
	if strings.Contains(msg, "credit insufficient balance") ||
		strings.Contains(msg, "insufficient credit") ||
		strings.Contains(msg, "don't have any credits") ||
		strings.Contains(msg, "do not have any credits") ||
		strings.Contains(msg, "out of credits") ||
		strings.Contains(msg, "no credits remaining") ||
		strings.Contains(msg, "insufficient_user_quota") ||
		strings.Contains(msg, "insufficient_quota") ||
		strings.Contains(msg, "insufficient balance") ||
		strings.Contains(msg, "insufficient user balance") ||
		strings.Contains(msg, "top up your user balance") ||
		strings.Contains(msg, "exceeded your current quota") ||
		strings.Contains(msg, "your credit balance is too low") ||
		strings.Contains(msg, "user quota not enough") ||
		strings.Contains(msg, "quota exhausted") ||
		strings.Contains(msg, "balance is not enough") ||
		strings.Contains(msg, "quota_exceeded") ||
		strings.Contains(msg, "user_quota_exhausted") ||
		strings.Contains(msg, "account_deactivated") ||
		strings.Contains(msg, "用量上限") ||
		strings.Contains(msg, "今日已用完") ||
		strings.Contains(msg, "额度已用完") ||
		strings.Contains(msg, "额度已用尽") ||
		strings.Contains(msg, "额度不足") ||
		strings.Contains(msg, "余额不足") ||
		// 上游 new-api 家族（本网关同源）在预扣费失败时回的是这句，
		// 2026-11-12 生产实测 #304：「预扣费额度失败, 用户剩余额度: ＄0.038174,
		// 需要预扣费额度: ＄0.067862」。不认它就会被 any-403 的权限分类接走，
		// 客户端看到的成因变成「渠道鉴权或分组权限异常」，与真实原因相反。
		strings.Contains(msg, "预扣费额度失败") ||
		// 「额度不够」的英文/中文措辞在上游侧并不统一。2026-11-12 生产同一时段
		// 就出现了四种没被上面任何一条命中的写法，它们全部落进 any-403 的权限
		// 分支或 relay 兜底分类——客户端看到的成因（鉴权/分组异常）与真实原因
		// （渠道账户欠费）完全相反，渠道也没按「确定性额度失效」冷却：
		//   「Insufficient user quota, remaining quota: ¥0.000000」
		//   「The available quota is insufficient for this request.」
		//   「Not enough quota to pre-consume for this request: ＄1.094442 remaining, ＄61.944000 required」
		//   「用户账户配额已耗尽，请先充值」
		// 上面的 hasExplicitRateLimitSignal 闸门已先行排除「额度不足 + 限流」的
		// 混合报文，所以这里可以放心按措辞收。
		strings.Contains(msg, "insufficient user quota") ||
		strings.Contains(msg, "quota is insufficient") ||
		strings.Contains(msg, "not enough quota") ||
		strings.Contains(msg, "配额已耗尽") ||
		strings.Contains(msg, "entitlement exhausted") ||
		strings.Contains(msg, "reached your weekly") ||
		strings.Contains(msg, "reached your daily") {
		return true
	}
	if code, typeStr, _, ok := openAIErrorFields(err.RelayError); ok {
		if strings.Contains(code, "insufficient") || strings.Contains(code, "quota") ||
			strings.Contains(typeStr, "insufficient") || strings.Contains(typeStr, "quota") {
			return true
		}
	}
	return false
}

func openAIErrorFields(value any) (code, typeStr, message string, ok bool) {
	switch oe := value.(type) {
	case types.OpenAIError:
		return strings.ToLower(fmt.Sprintf("%v", oe.Code)), strings.ToLower(oe.Type), strings.ToLower(oe.Message), true
	case *types.OpenAIError:
		if oe != nil {
			return strings.ToLower(fmt.Sprintf("%v", oe.Code)), strings.ToLower(oe.Type), strings.ToLower(oe.Message), true
		}
	}
	return "", "", "", false
}

func claudeErrorFields(value any) (typeStr, message string, ok bool) {
	switch ce := value.(type) {
	case types.ClaudeError:
		return strings.ToLower(ce.Type), strings.ToLower(ce.Message), true
	case *types.ClaudeError:
		if ce != nil {
			return strings.ToLower(ce.Type), strings.ToLower(ce.Message), true
		}
	}
	return "", "", false
}

// IsUpstreamRoutingError 判断是否为上游网关会话路由头缺失错误（通常返回 400）。
// 例如部分中间层中继（如 ioll.pp.ua）未正确透传 x-opencode-session / x-opencode-* 等请求头，
// 导致目标上游（如 OpenCode）拒绝服务并返回 "Request is missing x-opencode-session and cannot be routed efficiently."
// 这属于渠道代理配置缺陷而非客户端错误，应触发换渠道重试与熔断。
func IsUpstreamRoutingError(err *types.NewAPIError) bool {
	if err == nil {
		return false
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "x-opencode-session") ||
		strings.Contains(msg, "missingsessionid") ||
		strings.Contains(msg, "cannot be routed efficiently")
}

// IsThinkingModeHistoryError 判断是否为上游思考模式历史消息校验错误（通常返回 400）。
// 例如 SiliconFlow 等上游在 thinking mode 下严格要求多轮对话中历史 assistant 消息必须回传 reasoning_content，
// 而标准客户端 SDK（如 ZCode、OpenCode 等）历史消息未持久化该字段，导致特定渠道拒绝请求。
// 这属于渠道特性不兼容/上游校验错误，应触发换渠道重试与熔断隔离。
func IsThinkingModeHistoryError(err *types.NewAPIError) bool {
	if err == nil {
		return false
	}
	msg := strings.ToLower(err.Error())
	return (strings.Contains(msg, "reasoning_content") && strings.Contains(msg, "thinking mode")) ||
		strings.Contains(msg, "thinking mode must be passed back") ||
		strings.Contains(msg, "content[].thinking in the thinking mode must be passed back")
}

// IsReasoningHydrationError 判断是否为上游 Responses 推理水合（解密）失败错误（通常返回 400）。
//
// 当多轮对话历史中包含某 OpenAI 账号加密的 reasoning 项（rs_*，encrypted_content），
// 被路由或重试到不同 OpenAI 账号的上游时，上游无法解密，抛出：
// "The encrypted content for item rs_* could not be verified. Reason: reasoning hydration failed: Encrypted content could not be decrypted or parsed."
// 属于跨账号会话密文不兼容，网关应剥离历史加密项并触发重试自愈，不能视为渠道损坏。
func IsReasoningHydrationError(err *types.NewAPIError) bool {
	if err == nil {
		return false
	}
	if isHydrationMessage(strings.ToLower(err.Error())) {
		return true
	}
	// 上游也可能只把信号放在 code 里、message 留给中继包装文案。
	// 2026-11-12 生产实测 anyrouter（new-api 家族）回的是：
	//   {"error":{"message":"bad response status code 400 (request id: ...)",
	//             "type":"invalid_request_error","code":"invalid_encrypted_content"}}
	// message 完全不透明，唯一可辨的信号是 code。实测复现方式：往 input 里塞一条
	// 来自别的账号的 encrypted_content 即稳定触发。
	//
	// 认不出来的后果不只是「归类不准」：IsUpstreamRelayError 里那条
	// 「水合失败不算中继故障」的豁免会失效，于是健康渠道被判为
	// 上游中继代理异常并软降级 5 分钟；DecideRelayRetry 也不会打
	// StripResponsesReasoning，下一次重试照样带着跨账号密文再吃一次 400。
	if isHydrationCode(string(err.GetErrorCode())) {
		return true
	}
	if code, _, message, ok := openAIErrorFields(err.RelayError); ok {
		return isHydrationMessage(message) || isHydrationCode(code)
	}
	return false
}

// isHydrationCode 判断错误 code 是否表示「跨账号密文不可解密」。
// 只认 encrypted_content 这一族（invalid_encrypted_content 等），
// 不用宽松的 "encrypted" 以免把无关的加解密校验错误一起吞掉。
func isHydrationCode(code string) bool {
	code = strings.ToLower(code)
	return strings.Contains(code, "encrypted_content") || strings.Contains(code, "encrypted content")
}

// IsUpstreamDeserializationError 识别「上游把我们的请求体反序列化失败」类 400。
//
// 生产实证（2026-12-10，渠道 #78 cpa-kunyou，api.kunyou.asia）：
//
//	400 Invalid JSON data: Failed to deserialize the JSON body into the target type:
//	input: data did not match any variant of untagged enum ResponseInput at line 1 column 443959
//
// 成因是该渠道内部把 chat 请求转成 Responses 请求时，对无参 function 工具
// （properties 为空或缺省）生成了后端无法匹配的 item（根修见 openai sanitizer
// 的 SanitizeEmptyToolParameters）。但同类 Rust serde 网关（zmx.xyz.hr 等）可能
// 随时出现新的形状缺口，而 400 默认 status_not_retryable——一条请求在坏渠道上
// 直接整单终止，用户看到 503。因此凡是命中「上游自己承认在反序列化请求体」
// 措辞的错误，一律按渠道级不兼容处理：换渠道重试，不计客户端错误。
func IsUpstreamDeserializationError(err *types.NewAPIError) bool {
	if err == nil {
		return false
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "untagged enum") ||
		strings.Contains(msg, "failed to deserialize the json body") ||
		strings.Contains(msg, "invalid json data: failed to deserialize")
}

var (
	reRespFormatOnlyCN  = regexp.MustCompile("(?:仅支持|只支持|仅限|必须为|必须是)\\s*response_format\\s*(?:[=：:]\\s*)?['\"`]?(?:url|b64_json)['\"`]?|response_format\\s*(?:仅支持|只支持|仅限|必须为|必须是)\\s*['\"`]?(?:url|b64_json)['\"`]?")
	reRespFormatUnsupCN = regexp.MustCompile("不支持\\s*(?:response_format\\s*[=：:]?\\s*)?['\"`]?(?:b64_json|url)['\"`]?(?:\\s|$|[.,;，。；)）])")
	reRespFormatOnlyEN  = regexp.MustCompile("\\bonly\\s+supports?\\s+response_format\\s*(?:[=:]\\s*)?['\"`]?(?:url|b64_json)['\"`]?|\\bresponse_format\\s+(?:only\\s+supports?|must\\s+be)\\s+['\"`]?(?:url|b64_json)['\"`]?(?:\\s*$|\\s*[.,;)\\]]|\\s+(?:for|on|in|when|currently|right))")
	reRespFormatUnsupEN = regexp.MustCompile("(?:response_format\\s*[=:]?\\s*['\"`]?b64_json['\"`]?|['\"`]?b64_json['\"`]?)\\s+(?:is\\s+)?(?:not\\s+supported|unsupported)|\\bdoes\\s+not\\s+support\\s+(?:response_format\\s*[=:]?\\s*)?['\"`]?b64_json['\"`]?")

	reUpstreamHTTPTransportErr = regexp.MustCompile(`\b(?:post|get|put|delete|patch|head|options)\s+"https?://[^"]+":\s*(?:eof\b|unexpected eof\b|dial\b|read\b|write\b|tls:|http2:|remote error:|context deadline exceeded|net/http:|wsarecv|.*(?:connection reset|connection refused|broken pipe|i/o timeout|timeout|no such host|closed idle connection|handshake timeout))`)
)

// IsUpstreamTransportError 识别「上游自身回传原始 Go/HTTP 传输层断连/超时故障」的 5xx 错误
// （如 #343 在 /v1/responses 上返回的 `HTTP 500 internal_server_error`: `Post "https://.../v1/responses": EOF`），
// 以及本网关自身的 ErrorCodeDoRequestFailed。
// 这类错误属于上游出站链路瞬时故障而非客户端请求问题：应纳入 IsUpstreamRelayError
// 触发换渠道/熔断（BreakerRelay），并在终态对客户端脱敏且屏蔽为网关侧 503，
// 同时明确排除在不可逆自动禁用（classifyAutoDisable）之外。
func IsUpstreamTransportError(err *types.NewAPIError) bool {
	if err == nil {
		return false
	}
	if _, ok := IsProxyDialError(err); ok {
		return false
	}
	if err.StatusCode < http.StatusInternalServerError && err.GetErrorCode() != types.ErrorCodeDoRequestFailed {
		return false
	}
	if err.GetErrorCode() == types.ErrorCodeDoRequestFailed {
		return true
	}
	msg := strings.ToLower(err.Error())
	return reUpstreamHTTPTransportErr.MatchString(msg) ||
		strings.Contains(msg, "dial tcp ") ||
		strings.Contains(msg, "connection reset by peer") ||
		strings.Contains(msg, "tls: handshake timeout") ||
		strings.Contains(msg, "server closed idle connection")
}

// IsUpstreamUnsupportedResponseFormatError 识别「上游单渠道不支持客户端请求的生图
// response_format（如仅支持 url、不支持 b64_json）」的 400/422 错误。
// 生产实证（2026-12-15/16，渠道 #86 cpa-mlgb7-image）：`HTTP 400 bad_request`:
// "站点用户 API 目前仅支持 response_format=url"。此类报错并非渠道损坏，也非
// 客户端传了非法枚举值（如 `"url or b64_json"`），而是单渠道能力限制：
// 应换其他渠道重试（BreakerNone，绝不自动禁用，亦不得被 paramstrip 裁掉）。
func IsUpstreamUnsupportedResponseFormatError(err *types.NewAPIError) bool {
	if err == nil || (err.StatusCode != http.StatusBadRequest && err.StatusCode != http.StatusUnprocessableEntity) {
		return false
	}
	msg := strings.ToLower(strings.TrimSpace(err.Error()))
	if msg == "" || isUpstreamRetrySummaryWrapper(msg) {
		return false
	}
	// 客户端传了非法值触发「url 或 b64_json 二选一」参数提示时，换渠道同样无效，严禁重试。
	if strings.Contains(msg, "url or b64_json") ||
		strings.Contains(msg, "b64_json or url") ||
		strings.Contains(msg, "url, b64_json") ||
		strings.Contains(msg, "b64_json, url") ||
		strings.Contains(msg, "url/b64_json") ||
		strings.Contains(msg, "b64_json/url") {
		return false
	}
	return reRespFormatOnlyCN.MatchString(msg) ||
		reRespFormatUnsupCN.MatchString(msg) ||
		reRespFormatOnlyEN.MatchString(msg) ||
		reRespFormatUnsupEN.MatchString(msg)
}

// IsUpstreamOpaqueUnsupportedFieldError 识别「上游拒收某个字段但未点名字段名」的 400。
// 生产实证（2026-12-09～13，#515 adaption / #516 adaption-muse）：稳定返回 HTTP 400 +
// code=invalid_request + "The request contains an unsupported or invalid field"，
// 无字段名可供 paramstrip 自动学习；此前落入 status_not_retryable 中途掐死整条重试链且永不熔断。
func IsUpstreamOpaqueUnsupportedFieldError(err *types.NewAPIError) bool {
	if err == nil || err.StatusCode != http.StatusBadRequest {
		return false
	}
	if _, ok := IsParamNotSupportedError(err); ok {
		return false
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "the request contains an unsupported or invalid field")
}

// isHydrationMessage 是水合失败判据的唯一实现，三处调用点共用，避免口径漂移。
//
// 除了 "encrypted content could not be verified / decrypted" 这条主措辞，
// 还要认 #274 生产实测的另一种说法：上游会明确讲「这个 item 是在**另一个
// OpenAI 资源**（账号/项目）下创建的，必须用创建它的那个资源来访问」。
// 它一个字都不含 "hydration"，旧判据完全认不出，于是被当成普通 400 透传，
// 既不剥密文也不换渠道，同一段多轮历史每次重放都失败。
func isHydrationMessage(msg string) bool {
	if msg == "" {
		return false
	}
	if strings.Contains(msg, "reasoning hydration failed") ||
		(strings.Contains(msg, "encrypted content") && strings.Contains(msg, "could not be verified")) ||
		strings.Contains(msg, "encrypted content could not be decrypted") ||
		strings.Contains(msg, "encrypted content could not be parsed") {
		return true
	}
	// "This item was created under a different OpenAI resource. Please use the
	// same resource that created the item to access it."
	if strings.Contains(msg, "created under a different") &&
		(strings.Contains(msg, "openai resource") ||
			strings.Contains(msg, "use the same resource")) {
		return true
	}
	// 中文措辞（部分中转站本地化后透出）。
	if strings.Contains(msg, "加密内容") &&
		(strings.Contains(msg, "无法解密") || strings.Contains(msg, "无法解析") || strings.Contains(msg, "无法验证")) {
		return true
	}
	return false
}

// IsUpstreamToolCallStateLostError 判断是否为上游丢失工具调用会话状态错误（通常返回 400）。
//
// 客户端（如 codex CLI）续接一次工具调用时只带上一轮的 call_id，并不回传该调用的完整上下文；
// 上游若在自己的会话存储里找不到这个 call_id，就会返回「找不到可消费的工具调用状态：call_id=...」。
//
// 对本网关而言触发条件几乎总是自己造成的：渠道亲和（会话粘性）只存在于进程内存中，
// 蓝绿发布或重启后记录清空，续接请求便会被路由到当初产生该 call_id 的渠道之外，
// 上游自然认不出这个 call_id。这类错误要能被单独识别，好在回给客户端时替换成
// 有成因、有出路的说明，而不是把上游那句对使用者毫无信息量的话原样透出去。
//
// 仍刻意排除 401/403/429：这些码下的真实成因是凭据/权限/限流，与「会话状态丢失」
// 无关，此时命中会把凭据错误改写成「不是你的凭据有问题」，误导客户端。
func IsUpstreamToolCallStateLostError(err *types.NewAPIError) bool {
	if err == nil {
		return false
	}
	if err.StatusCode == http.StatusUnauthorized ||
		err.StatusCode == http.StatusForbidden ||
		err.StatusCode == http.StatusTooManyRequests {
		return false
	}
	msg := strings.ToLower(err.Error())
	if strings.Contains(msg, "找不到可消费的工具调用状态") {
		return true
	}
	// 「工具调用状态」+「call_id」的组合必须再带明确的丢失语义，否则会把
	// 「工具调用状态校验失败：call_id 不能为空」这类真实的客户端错误误判进来，
	// 回给客户端一句「不是你的请求有问题，请重试」诱导无意义重试。
	if strings.Contains(msg, "工具调用状态") && strings.Contains(msg, "call_id") &&
		(strings.Contains(msg, "找不到") || strings.Contains(msg, "缺失") ||
			strings.Contains(msg, "丢失") || strings.Contains(msg, "失效")) {
		return true
	}
	return strings.Contains(msg, "no consumable tool call state") ||
		strings.Contains(msg, "tool call state not found") ||
		strings.Contains(msg, "no tool call state found") ||
		strings.Contains(msg, "unable to find tool call state") ||
		strings.Contains(msg, "unknown tool call state")
}

// IsUpstreamPermissionError 判断是否为上游渠道权限/分组无权访问/TokenPlan不支持等错误（通常返回 403 或 404）。
// 例如聚合中继站（One-API/New-API 等）返回 "无权访问 按量分组 分组"、"user_group_no_permission"、
// "当前分组本时段不可调用"、"当前分组无可用渠道"，或订阅计划返回 "deepseek-v4-flash is not supported by TokenPlan"。
// 这类错误属于上游渠道配置、分组或套餐权限缺陷，而非下游客户端认证失败。
// 应触发换渠道重试与即时熔断隔离，并在透传保护中映射为网关侧故障码（503，见 controller/relay.go）
// 避免客户端把上游配置缺陷误当成自己的凭证错误而终止会话。
//
// 2026-11-15 生产故障（渠道 #365 火山方舟 CodingPlan）补入订阅失效识别：
// 上游订阅过期返回 HTTP 400 + code=InvalidSubscription + "does not have a
// valid CodingPlan subscription, or your subscription has expired"。此前该
// 形状在所有分类器全部漏判，落入 status_not_retryable 提前终止重试——失效
// 渠道既不换渠道也不熔断，留在轮转里反复接流量（00:45-00:46 十秒一次持续
// 462 次）。它本质是渠道账号的套餐订阅问题，与 "not supported by TokenPlan"
// 同族，归入本分类后由既有链路统一处置：换渠道重试、BreakerPermission 单次
// 熔断、终态 sanitize + 503 盾。
func IsUpstreamPermissionError(err *types.NewAPIError) bool {
	if err == nil {
		return false
	}
	// 上游路由池无可用渠道（如 #279 返回 HTTP 403 + "no channel is currently available"）
	// 属于瞬时路由池耗尽而非渠道凭据/分组权限缺陷，必须让位于 IsRoutingExhaustedError / IsUpstreamRelayError。
	if IsRoutingExhaustedError(err) {
		return false
	}
	if err.StatusCode == http.StatusForbidden {
		return true
	}
	msg := strings.ToLower(err.Error())
	if strings.Contains(msg, "无权访问") ||
		strings.Contains(msg, "按量分组") ||
		strings.Contains(msg, "user_group_no_permission") ||
		strings.Contains(msg, "group_no_permission") ||
		strings.Contains(msg, "not authorized for this group") ||
		strings.Contains(msg, "not supported by tokenplan") ||
		strings.Contains(msg, "not supported by token plan") ||
		strings.Contains(msg, "is not supported by tokenplan") ||
		strings.Contains(msg, "is not supported by token plan") ||
		IsUpstreamSubscriptionInvalidError(err) ||
		strings.Contains(msg, "permission denied") ||
		strings.Contains(msg, "permission_denied") ||
		strings.Contains(msg, "operation not allowed") ||
		strings.Contains(msg, "your account is not authorized") ||
		strings.Contains(msg, "not allowed for user type") ||
		(strings.Contains(msg, "当前分组") && (strings.Contains(msg, "不可调用") || strings.Contains(msg, "无可用渠道") || strings.Contains(msg, "无权"))) {
		return true
	}
	if isUpstreamSubscriptionInvalidCode(err) {
		return true
	}
	if oe, ok := err.RelayError.(types.OpenAIError); ok {
		codeStr := strings.ToLower(fmt.Sprintf("%v", oe.Code))
		typeStr := strings.ToLower(oe.Type)
		msgStr := strings.ToLower(oe.Message)
		if strings.Contains(codeStr, "group_no_permission") ||
			strings.Contains(codeStr, "user_group_no_permission") ||
			strings.Contains(codeStr, "permission_denied") ||
			strings.Contains(typeStr, "group_no_permission") ||
			strings.Contains(typeStr, "permission_denied") ||
			strings.Contains(msgStr, "无权访问") ||
			strings.Contains(msgStr, "not supported by tokenplan") ||
			strings.Contains(msgStr, "is not supported by tokenplan") ||
			strings.Contains(msgStr, "not allowed for user type") {
			return true
		}
	} else if poe, ok := err.RelayError.(*types.OpenAIError); ok && poe != nil {
		codeStr := strings.ToLower(fmt.Sprintf("%v", poe.Code))
		typeStr := strings.ToLower(poe.Type)
		msgStr := strings.ToLower(poe.Message)
		if strings.Contains(codeStr, "group_no_permission") ||
			strings.Contains(codeStr, "user_group_no_permission") ||
			strings.Contains(codeStr, "permission_denied") ||
			strings.Contains(typeStr, "group_no_permission") ||
			strings.Contains(typeStr, "permission_denied") ||
			strings.Contains(msgStr, "无权访问") ||
			strings.Contains(msgStr, "not supported by tokenplan") ||
			strings.Contains(msgStr, "is not supported by tokenplan") ||
			strings.Contains(msgStr, "not allowed for user type") {
			return true
		}
	}
	return false
}

// IsUpstreamSubscriptionInvalidError 判定上游订阅失效（确定性失效，不会自愈）。
// 火山方舟 CodingPlan 过期：HTTP 400 + code=InvalidSubscription（或
// invalid_subscription 等同族码）+ "does not have a valid (CodingPlan)
// subscription" / "subscription has expired" 措辞。本质是渠道账号的套餐
// 订阅问题，与 "not supported by TokenPlan" 同族——**必须人工换 key/续订
// 才能恢复**，留在池子里等于每个请求白烧一轮换渠道重试。
//
// 该函数是订阅失效的唯一判定源，两处消费方复用同一实现，禁止各自抄写措辞：
//   - 熔断侧：IsUpstreamPermissionError 归入 permission 类（可逆熔断换道）；
//   - 自动禁用侧：service.classifyAutoDisable 归入 subscription_invalid
//     佐证类别（不可逆摘除，阈值 3 次窗口 600s）。
//
// 2026-11-16 深修背景：11-15 根修（2cf92c0fb）只补了熔断分类器，自动禁用的
// 四条判据（状态码表 401/403/404、关键词表、model_unavailable、channel_error）
// 对 400+InvalidSubscription 全漏——渠道 #365 全天 821 次 400，永远在
// 「熔断→冷却到期→回池→再 400」里打转，永不退池。
func IsUpstreamSubscriptionInvalidError(err *types.NewAPIError) bool {
	if err == nil {
		return false
	}
	if isUpstreamSubscriptionInvalidCode(err) {
		return true
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "does not have a valid codingplan subscription") ||
		strings.Contains(msg, "does not have a valid subscription") ||
		strings.Contains(msg, "your subscription has expired") ||
		// 2026-11-29 生产实测（渠道 #440，HTTP 402）："Your organization has no
		// active subscription. Choose a plan to send requests, or contact
		// support." 402 不在自动禁用状态码表里、措辞也不与上面任何一条构成子串，
		// 渠道 3h 内 11 次 402 在熔断与回池之间打转，最后靠人工禁用。带主语
		// "has no active subscription" 才认，裸 "no active subscription" 可能是
		// 文档或提示片段。
		strings.Contains(msg, "has no active subscription") ||
		// 2026-12-03 生产实测（渠道 #486）：前置 SSE 错误帧返回
		// `refreshticket errcode=40030（登录态失效，请重新打开做个小工具登录）`。
		strings.Contains(msg, "登录态失效") ||
		strings.Contains(msg, "errcode=40030")
}

// isUpstreamSubscriptionInvalidCode 识别上游报文里结构化的订阅失效错误码。
// 火山方舟 CodingPlan 过期时返回 HTTP 400 + code=InvalidSubscription；部分
// 上游用 invalid_subscription。消息措辞可能被中转站改写，结构化 code 是
// 更稳的信号，所以 code 与消息两条路都收。仅 InvalidSubscription /
// invalid_subscription 有生产实证（2026-11-15 渠道 #365 故障）；其余两个码
// 是同族推测扩展，语义上只可能来自上游订阅体系，误纳面积极窄。
func isUpstreamSubscriptionInvalidCode(err *types.NewAPIError) bool {
	if err == nil {
		return false
	}
	return isSubscriptionInvalidCodeStr(string(err.GetErrorCode())) ||
		isSubscriptionInvalidCodeStr(relayErrorCodeString(err.RelayError))
}

// relayErrorCodeString 取 RelayError 里的结构化 code，无结构化字段则空串。
func relayErrorCodeString(relayErr any) string {
	switch oe := relayErr.(type) {
	case types.OpenAIError:
		return fmt.Sprintf("%v", oe.Code)
	case *types.OpenAIError:
		if oe == nil {
			return ""
		}
		return fmt.Sprintf("%v", oe.Code)
	}
	return ""
}

func isSubscriptionInvalidCodeStr(code string) bool {
	switch strings.ToLower(code) {
	case "invalidsubscription", "invalid_subscription",
		"subscription_expired", "subscription_not_found":
		return true
	}
	return false
}

// IsUpstreamRelayError 判断是否为上游聚合中继站（如 One-API、New-API 等）自身代理转发失败的报错（通常返回 400/404/500/502 等）。
// 很多聚合中继站向上游发送请求失败时，会将上游状态码包装并返回 HTTP 400，带有 "来自上游渠道的报错: bad response status code 400"
// 或 "bad response status code"、"unknown provider for model"、"[上游问题]"、"[渠道出错]" 等特征。
// 这属于渠道代理侧的可用性故障，而非客户端请求本身格式错误（Bad Request），应触发换渠道重试与即时熔断。
//
// 注意本函数与其它分类器**有意重叠**：permission / thinking 类错误也会被它认下。
// controller/relay.go 的熔断分支因此必须是严格的 if/else-if 链（特异性序），
// 否则同一次失败会命中多个分支、触发多次 tripBreaker（2026-10 review P2 实证）。
func IsUpstreamRelayError(err *types.NewAPIError) bool {
	if err == nil {
		return false
	}
	// 前置/本地代理自身拨号不可达时，请求并未触达上游渠道，不得按中继代理失效熔断渠道。
	if _, ok := IsProxyDialError(err); ok {
		return false
	}
	// 429 或限流/并发超限属于上游频次/并发瞬时限制，绝非中继代理网关故障，不应归为中继代理失效
	if err.StatusCode == http.StatusTooManyRequests || IsUpstreamRateLimitError(err) {
		return false
	}
	// 若为参数不支持类的 400 错误（如 thinking、reasoning_effort 等），优先由参数裁剪机制处理，不计入上游中继失效熔断
	if _, ok := IsParamNotSupportedError(err); ok {
		return false
	}
	// Responses 推理水合（解密）失败属于跨账号多轮会话密文不兼容，剥离密文重试即可自愈，不得归为中继代理失效熔断
	if IsReasoningHydrationError(err) {
		return false
	}
	// 上游 400 报 invalid codex request 或 code invalid_responses_request 属于 Codex 协议/字段校验问题，
	// 绝非中继代理网关故障，不得归为中继代理失效熔断
	if IsCodexValidationBadRequest(err) {
		return false
	}
	if IsUpstreamSessionTurnLimitError(err) {
		return false
	}
	if IsUpstreamContextWindowExceededError(err) {
		return false
	}
	if IsUpstreamUnsupportedResponseFormatError(err) {
		return false
	}
	if IsRoutingExhaustedError(err) {
		return true
	}
	if IsThinkingModeHistoryError(err) {
		return true
	}
	if IsUpstreamPermissionError(err) {
		return true
	}
	if IsUpstreamTransportError(err) {
		return true
	}
	msg := strings.ToLower(err.Error())
	if strings.Contains(msg, "来自上游渠道") ||
		strings.Contains(msg, "bad response status code") ||
		strings.Contains(msg, "bad_response_status_code") ||
		strings.Contains(msg, "上游问题") ||
		strings.Contains(msg, "渠道出错") ||
		strings.Contains(msg, "upstream request failed") ||
		strings.Contains(msg, "error from provider") ||
		strings.Contains(msg, "unknown provider for model") ||
		strings.Contains(msg, "no available channel for model") ||
		strings.Contains(msg, "no available channel") ||
		strings.Contains(msg, "no available model instance") ||
		strings.Contains(msg, "无可用渠道") ||
		strings.Contains(msg, "暂无可用渠道") ||
		strings.Contains(msg, "所有渠道均不可用") ||
		strings.Contains(msg, "当前分组无可用渠道") ||
		strings.Contains(msg, "暂不可用") ||
		strings.Contains(msg, "暂时不可用") ||
		// 网关侧模型禁用/暂不可用措辞只在 IsUpstreamGatewayModelDisabled 维护一份
		IsUpstreamGatewayModelDisabled(err) ||
		strings.Contains(msg, "model is not supported") ||
		strings.Contains(msg, "model not supported") ||
		strings.Contains(msg, "channel is not available") ||
		strings.Contains(msg, "upstream error") ||
		strings.Contains(msg, "upstream failure") ||
		strings.Contains(msg, "upstream connect error") ||
		strings.Contains(msg, "upstream reset") ||
		strings.Contains(msg, "upstream connection error") ||
		strings.Contains(msg, "provider error") ||
		strings.Contains(msg, "provider returned error") ||
		strings.Contains(msg, "channel error") ||
		strings.Contains(msg, "relay error") ||
		strings.Contains(msg, "proxy error") ||
		strings.Contains(msg, "gateway error") ||
		strings.Contains(msg, "channel timeout") ||
		strings.Contains(msg, "service temporarily unavailable") ||
		strings.Contains(msg, "service is temporarily unavailable") ||
		strings.Contains(msg, "group_daily_usage_authorization_unavailable") ||
		strings.Contains(msg, "upstream service unavailable") ||
		strings.EqualFold(strings.TrimSpace(msg), "bad request") ||
		strings.EqualFold(strings.TrimSpace(msg), "status_code=400, bad request") ||
		strings.HasSuffix(msg, ", bad request") {
		return true
	}
	if oe, ok := err.RelayError.(types.OpenAIError); ok {
		typeStr := strings.ToLower(oe.Type)
		codeStr := strings.ToLower(fmt.Sprintf("%v", oe.Code))
		if isRelayErrorTypeOrCode(typeStr, codeStr) {
			return true
		}
	} else if poe, ok := err.RelayError.(*types.OpenAIError); ok && poe != nil {
		typeStr := strings.ToLower(poe.Type)
		codeStr := strings.ToLower(fmt.Sprintf("%v", poe.Code))
		if isRelayErrorTypeOrCode(typeStr, codeStr) {
			return true
		}
	}
	return false
}

func isRelayErrorTypeOrCode(typeStr, codeStr string) bool {
	relayKeywords := []string{
		"upstream_relay_error",
		"upstream_error",
		"upstream_failure",
		"one_api_error",
		"new_api_error",
		"pm_api_error",
		"gateway_error",
		"provider_error",
		"channel_error",
		"relay_error",
		"proxy_error",
		"router_error",
		"upstream_unavailable",
		"upstream_status_error",
		"channel_status_error",
		"group_daily_usage_authorization_unavailable",
	}
	for _, kw := range relayKeywords {
		if typeStr != "" && strings.Contains(typeStr, kw) {
			return true
		}
		if codeStr != "" && codeStr != string(types.ErrorCodeBadResponseStatusCode) && codeStr != string(types.ErrorCodeBadResponse) && strings.Contains(codeStr, kw) {
			return true
		}
	}
	return false
}

// isCapacitySignal recognizes explicit upstream model/service overload signals.
// Keep this narrow: request/account/context capacity errors are not transient
// channel capacity, and generic local error text is not upstream evidence.
func isCapacitySignal(code, typeStr, message string) bool {
	machine := map[string]struct{}{
		"at_capacity":             {},
		"capacity_exceeded":       {},
		"model_at_capacity":       {},
		"model_capacity_exceeded": {},
		"gateway_capacity":        {},
		"server_overloaded":       {},
		"overloaded_error":        {},
	}
	if _, ok := machine[code]; ok {
		return true
	}
	if _, ok := machine[typeStr]; ok {
		return true
	}
	return strings.Contains(message, "selected model is at capacity") ||
		strings.Contains(message, "model is at capacity") ||
		strings.Contains(message, "no capacity available") ||
		strings.Contains(message, "capacity is temporarily unavailable") ||
		strings.Contains(message, "server is temporarily overloaded") ||
		strings.Contains(message, "server is overloaded") ||
		strings.Contains(message, "currently overloaded") ||
		strings.Contains(message, "temporarily overloaded") ||
		strings.Contains(message, "buffering capacity is exhausted") ||
		strings.Contains(message, "capacity is exhausted") ||
		strings.Contains(message, "负载已饱和") ||
		strings.Contains(message, "负载已经达到上限") ||
		strings.Contains(message, "负载已达到上限")
}

func upstreamCapacitySignal(err *types.NewAPIError) bool {
	if err == nil || IsUpstreamQuotaError(err) {
		return false
	}
	switch err.GetErrorType() {
	case types.ErrorTypeOpenAIError:
		code, typeStr, message, ok := openAIErrorFields(err.RelayError)
		return ok && isCapacitySignal(code, typeStr, message)
	case types.ErrorTypeClaudeError:
		typeStr, message, ok := claudeErrorFields(err.RelayError)
		return ok && isCapacitySignal("", typeStr, message)
	}

	// Some relay paths preserve an upstream JSON error inside a generic
	// NewAPIError. Parse only that explicit envelope; do not classify arbitrary
	// local error prose as an upstream capacity signal.
	var envelope struct {
		Error *types.OpenAIError `json:"error"`
	}
	if json.Unmarshal([]byte(err.Error()), &envelope) == nil && envelope.Error != nil {
		code, typeStr, message, ok := openAIErrorFields(envelope.Error)
		return ok && isCapacitySignal(code, typeStr, message)
	}
	return false
}

// IsUpstreamCapacityError reports a structured upstream model/service capacity
// signal. It deliberately ignores arbitrary NewAPIError text and local errors.
func IsUpstreamCapacityError(err *types.NewAPIError) bool {
	return upstreamCapacitySignal(err)
}

// IsUpstreamRateLimitError 判断是否为上游瞬时频次限流或并发超限错误（如 429 Too Many Requests、最多同时处理1个请求、rpm/tpm 超限等）。
// 区别于配额永久耗尽（IsUpstreamQuotaError），限流通常在短时间（几秒到几十秒）后自动解除，
// 不应触发长达数百秒的常规硬熔断，而应采用短冷却（默认 30 秒）并触发换渠道重试，避免健康渠道被过度隔离导致全池瘫痪。
func IsUpstreamRateLimitError(err *types.NewAPIError) bool {
	if err == nil {
		return false
	}
	// 真正的额度/欠费耗尽优先归入 QuotaError 处理
	if IsUpstreamQuotaError(err) {
		return false
	}
	if err.StatusCode == http.StatusTooManyRequests {
		return true
	}
	if upstreamCapacitySignal(err) {
		return true
	}
	return hasExplicitRateLimitSignal(err)
}

// IsUpstreamMaxTokensTooLarge 判断上游 400 是否只说「max_tokens 超出该渠道上限」
// 却不给具体数值（数值型报文由 ParseMaxCompletionTokensLimit 解析并钳制）。
//
// 生产实测渠道 #425：「Слишком большой max_tokens для этой модели. Уменьши
// значение и повтори.」近 3h 让 7 个 glm-5.3-flash 请求直接 400 给客户端，而
// 同模型其他渠道接受同样的 max_tokens。上限是渠道自己的，换渠道即可。
func IsUpstreamMaxTokensTooLarge(err *types.NewAPIError) bool {
	if err == nil || err.StatusCode != http.StatusBadRequest {
		return false
	}
	if IsUpstreamContextWindowExceededError(err) {
		return false
	}
	msg := strings.ToLower(err.Error())
	if isUpstreamRetrySummaryWrapper(msg) {
		return false
	}
	if !strings.Contains(msg, "max_tokens") && !strings.Contains(msg, "max_completion_tokens") && !strings.Contains(msg, "max_output_tokens") {
		return false
	}
	for _, phrase := range []string{"too large", "too big", "exceed", "слишком больш"} {
		if strings.Contains(msg, phrase) {
			return true
		}
	}
	return false
}

// IsUpstreamContextWindowExceededError 判断是否为输入超过单渠道模型上下文窗口上限的 400/413/422 错误
// （如 #90 返回 HTTP 400 + code="context_window_exceeded": "The input exceeds the model's context window: 164221 > 128000"）。
// 这类错误源于单渠道上游窗口配置较小而非渠道损坏：应允许换更大窗口的候选渠道重试，
// 但绝不可计入渠道熔断或触发不可逆自动禁用。
func IsUpstreamContextWindowExceededError(err *types.NewAPIError) bool {
	if err == nil {
		return false
	}
	switch err.StatusCode {
	case http.StatusBadRequest, http.StatusRequestEntityTooLarge, http.StatusUnprocessableEntity:
	default:
		return false
	}
	for _, rawCode := range []string{string(err.GetErrorCode()), relayErrorCodeString(err.RelayError)} {
		switch strings.ToLower(strings.TrimSpace(rawCode)) {
		case "context_window_exceeded", "context_length_exceeded":
			return true
		}
	}
	hasWindowPhrase := func(msg string) bool {
		if msg == "" {
			return false
		}
		return strings.Contains(msg, "exceeds the model's context window") ||
			strings.Contains(msg, "exceeds the context window") ||
			strings.Contains(msg, "maximum context length") ||
			strings.Contains(msg, "context_window_exceeded") ||
			strings.Contains(msg, "context_length_exceeded")
	}
	if hasWindowPhrase(strings.ToLower(err.Error())) {
		return true
	}
	if _, _, message, ok := openAIErrorFields(err.RelayError); ok && hasWindowPhrase(message) {
		return true
	}
	return false
}

// IsUpstreamSessionTurnLimitError 判断是否为单渠道上游对单个会话轮数的自定义上限错误
// （如 #410 返回 HTTP 400 + error_code="session_turn_limit_exceeded"：
// 「当前会话模型已回复 100 轮，达到上限... This conversation has reached 100 model turns」）。
// 该限制属于单渠道上游策略而非客户端格式错误，且该渠道对短会话完全健康：
// 网关应解除会话亲和绑定并换其他无此轮数限制的渠道重试，同时绝不计入渠道故障或自动禁用。
func IsUpstreamSessionTurnLimitError(err *types.NewAPIError) bool {
	if err == nil {
		return false
	}
	for _, rawCode := range []string{string(err.GetErrorCode()), relayErrorCodeString(err.RelayError)} {
		switch strings.ToLower(strings.TrimSpace(rawCode)) {
		case "session_turn_limit_exceeded", "session_turn_limit", "turn_limit_exceeded", "conversation_turn_limit_exceeded":
			return true
		}
	}
	hasTurnLimitText := func(msg string) bool {
		if msg == "" {
			return false
		}
		return strings.Contains(msg, "session_turn_limit_exceeded") ||
			(strings.Contains(msg, "会话") && strings.Contains(msg, "轮") && strings.Contains(msg, "上限")) ||
			(strings.Contains(msg, "conversation has reached") && strings.Contains(msg, "turns"))
	}
	if hasTurnLimitText(strings.ToLower(err.Error())) {
		return true
	}
	if _, _, message, ok := openAIErrorFields(err.RelayError); ok && hasTurnLimitText(message) {
		return true
	}
	return false
}

// IsCodexValidationBadRequest 判断是否为 Codex / Responses 接口由于请求参数格式、缺失必要字段或特定后端协议校验返回的 400 Bad Request（如 "invalid codex request"、code="invalid_responses_request"）。
// 这属于请求体校验或单后端协议匹配问题，绝非中继代理网关故障，不得触发整渠道熔断。
func IsCodexValidationBadRequest(err *types.NewAPIError) bool {
	if err == nil {
		return false
	}
	// 会话标识冲突同样以 400 出现，但它描述的是**客户端请求头与已建立会话的
	// 身份字段互相矛盾**（例如同一条 WS/SSE 会话上换了 request type 或来源），
	// 换渠道重试即可自愈；绝不能因为它落在 400 就按参数/请求错误停掉重试，
	// 更不能据此熔断整渠道。
	if isCodexSessionIdentityConflict(err) {
		return true
	}
	if err.StatusCode != http.StatusBadRequest {
		return false
	}
	msg := strings.ToLower(err.Error())
	if strings.Contains(msg, "invalid codex request") ||
		strings.Contains(msg, "invalid_codex_request") ||
		strings.Contains(msg, "invalid_responses_request") {
		return true
	}
	if oe, ok := err.RelayError.(types.OpenAIError); ok {
		codeStr := strings.ToLower(fmt.Sprintf("%v", oe.Code))
		if strings.Contains(codeStr, "invalid_responses_request") || strings.Contains(codeStr, "invalid_codex_request") {
			return true
		}
	} else if poe, ok := err.RelayError.(*types.OpenAIError); ok && poe != nil {
		codeStr := strings.ToLower(fmt.Sprintf("%v", poe.Code))
		if strings.Contains(codeStr, "invalid_responses_request") || strings.Contains(codeStr, "invalid_codex_request") {
			return true
		}
	}
	return false
}

// isCodexSessionIdentityConflict 识别 Codex 会话身份标识冲突。
//
// 上游原话（生产实测）：
//
//	code: codex_session_identity_conflict
//	message: 会话标识、来源或请求类型字段存在冲突
//
// 与单后端协议校验（invalid_codex_request）的区别只在**成因**：这里是同一会话
// 被复用到不同身份上，换渠道/重连即可自愈；两者都绝不能计入渠道故障。
func isCodexSessionIdentityConflict(err *types.NewAPIError) bool {
	msg := strings.ToLower(err.Error())
	if strings.Contains(msg, "codex_session_identity_conflict") ||
		strings.Contains(msg, "会话标识、来源或请求类型字段存在冲突") ||
		strings.Contains(msg, "session identity conflict") {
		return true
	}
	for _, value := range []any{err.RelayError} {
		switch e := value.(type) {
		case types.OpenAIError:
			codeStr := strings.ToLower(fmt.Sprintf("%v", e.Code))
			if strings.Contains(codeStr, "codex_session_identity_conflict") {
				return true
			}
		case *types.OpenAIError:
			if e != nil {
				codeStr := strings.ToLower(fmt.Sprintf("%v", e.Code))
				if strings.Contains(codeStr, "codex_session_identity_conflict") {
					return true
				}
			}
		}
	}
	return false
}

// IsResponsesAPINotSupportedError 识别「这条上游根本不支持 Responses API」。
//
// 生产实测（渠道 #368，cpolar 隧道后的 Codex 兼容层）：
//
//	400 api_not_supported
//	Responses API does not supported, for Codex users: Downgrade to 0.80.0.
//	| 不支持Responses API，Codex用户请降级到0.80.0。
//
// 这是**渠道能力**问题：该渠道永远服务不了 Responses 请求，但同一条渠道上的
// chat/completions 完全正常。因此：
//   - 必须换渠道重试（否则每个 Responses 请求都白撞一次）；
//   - 熔断只能落在 (渠道, 模型) 这一对（ScopeModel）；
//   - **绝不能**走 IsUpstreamModelUnavailableError 那条「模型不存在」的
//     不可逆自动禁用判据——模型在，只是这个协议不被支持。
func IsResponsesAPINotSupportedError(err *types.NewAPIError) bool {
	if err == nil {
		return false
	}
	msg := strings.ToLower(err.Error())
	if strings.Contains(msg, "responses api does not supported") ||
		strings.Contains(msg, "responses api does not support") ||
		strings.Contains(msg, "responses api is not supported") ||
		strings.Contains(msg, "不支持responses api") ||
		(strings.Contains(msg, "api_not_supported") && strings.Contains(msg, "responses")) {
		return true
	}
	if oe, ok := err.RelayError.(types.OpenAIError); ok {
		codeStr := strings.ToLower(fmt.Sprintf("%v", oe.Code))
		msgStr := strings.ToLower(oe.Message)
		if strings.Contains(codeStr, "api_not_supported") ||
			strings.Contains(msgStr, "responses api does not supported") ||
			strings.Contains(msgStr, "不支持responses api") {
			return true
		}
	} else if poe, ok := err.RelayError.(*types.OpenAIError); ok && poe != nil {
		codeStr := strings.ToLower(fmt.Sprintf("%v", poe.Code))
		msgStr := strings.ToLower(poe.Message)
		if strings.Contains(codeStr, "api_not_supported") ||
			strings.Contains(msgStr, "responses api does not supported") ||
			strings.Contains(msgStr, "不支持responses api") {
			return true
		}
	}
	return false
}

// IsSelfHealingQuotaError 识别「会自动恢复的周期性/重置型额度耗尽」。
//
// 与 IsUpstreamQuotaError 的区别是**时间维度**：后者描述的是「这条凭据没钱了」
// ——充值或用完即止，靠熔断或人工处理；这里描述的是一天后/一个周期后必然
// 归零重置的额度，**不做任何动作它自己就会好**。
//
// 因此这类错误：
//   - 可以换渠道重试（当轮确实拿不到这条渠道的额度）；
//   - 但**绝不能**计入不可逆的自动禁用判据 —— 把一个「明天 0 点自动恢复」的
//     渠道永久摘掉，等于每天都要人工救一次。
//
// 生产实测：渠道 #394 的免费模型池每天 10M token，耗尽后返回
// "The shared daily limit for the free models is exhausted ... resets at
// 00:00 Moscow time"，旧判据把它当额度耗尽，持续收集佐证。
func IsSelfHealingQuotaError(err *types.NewAPIError) bool {
	if err == nil {
		return false
	}
	msg := strings.ToLower(err.Error())
	// 明确的「会重置」信号：出现任何一个，就说明这是周期额度而非欠费。
	if strings.Contains(msg, "resets at") ||
		strings.Contains(msg, "resets in") ||
		strings.Contains(msg, "reset at") ||
		strings.Contains(msg, "will reset") ||
		strings.Contains(msg, "点重置") ||
		strings.Contains(msg, "重置") {
		return true
	}
	// 周期型额度标识。
	if strings.Contains(msg, "free_daily_limit_exceeded") ||
		strings.Contains(msg, "daily usage limit exceeded") ||
		strings.Contains(msg, "free usage limit reached") ||
		strings.Contains(msg, "quota_7d") ||
		strings.Contains(msg, "7 天额度") ||
		strings.Contains(msg, "七天额度") ||
		strings.Contains(msg, "今日可用额度不足") ||
		strings.Contains(msg, "已达到周期限制") ||
		strings.Contains(msg, "每日签到") ||
		strings.Contains(msg, "签到领额度") ||
		strings.Contains(msg, "monthly quota") ||
		strings.Contains(msg, "免费模型") ||
		strings.Contains(msg, "throttling.burstrate") ||
		strings.Contains(msg, "throttling exception") ||
		strings.Contains(msg, "exceeded your current quota for the day") {
		return true
	}
	// "reached your daily/weekly limit ... 24 hours" 这类带恢复时间窗的措辞。
	if (strings.Contains(msg, "daily") || strings.Contains(msg, "weekly") || strings.Contains(msg, "today")) &&
		(strings.Contains(msg, "limit") || strings.Contains(msg, "quota") || strings.Contains(msg, "exhausted")) {
		return true
	}
	if strings.Contains(msg, "24 hour") || strings.Contains(msg, "daily limit") {
		return true
	}
	// TPM/RPM 之类的频次额度本身就是自动恢复的。
	if rateLimitUnitRe.MatchString(msg) {
		return true
	}
	return false
}

// IsUpstreamModelUnavailableError 判断是否为「这个渠道永远不会好」的上游失效。
//
// 与 IsUpstreamRelayError 那一类瞬时故障的区别：那些换个时间/换个渠道就好，
// 熔断一小时后自动恢复即可；这里的两类不会自愈，重试再多次也是同样结果，
// 于是每一次命中都要白白消耗一整轮换渠道重试预算：
//
//  1. 模型映射失效：渠道声明的某个模型在上游已不存在（"模型不存在"、
//     "model not found"、"unknown model"、"no such model"）。生产实测一天 101 次，
//     集中在 4 个渠道上，且默认自动禁用状态码只有 401，这些渠道永远不会下线。
//  2. OAuth 凭据刷新失效："oauth2: cannot fetch token"，refresh token 已被上游
//     撤销或过期，渠道再也无法取得访问令牌。
//
// 判据刻意保守：只认上游明确表达的确定性失效，不含 5xx、限流、额度耗尽——
// 那三类都会随时间自愈，误禁用会把健康渠道踢出池子。
func IsUpstreamModelUnavailableError(err *types.NewAPIError) bool {
	if err == nil {
		return false
	}
	if IsResponsesAPINotSupportedError(err) || IsUpstreamRateLimitError(err) {
		return false
	}
	msg := strings.ToLower(err.Error())
	if isUpstreamRetrySummaryWrapper(msg) {
		return false
	}
	// 网关侧临时不可用是本判据的子集（同样换渠道重试 + 按模型熔断），措辞只在
	// IsUpstreamGatewayModelDisabled 维护一份，避免两份关键词表漂移。
	if IsUpstreamGatewayModelDisabled(err) {
		return true
	}
	if !IsRoutingExhaustedError(err) && err.StatusCode < http.StatusInternalServerError &&
		(strings.EqualFold(string(err.GetErrorCode()), "model_not_found") ||
			strings.EqualFold(relayErrorCodeString(err.RelayError), "model_not_found")) {
		return true
	}
	return strings.Contains(msg, "模型不存在") ||
		strings.Contains(msg, "模型不可用") ||
		strings.Contains(msg, "model not found") ||
		strings.Contains(msg, "model_not_found") ||
		strings.Contains(msg, "unknown model") ||
		strings.Contains(msg, "no such model") ||
		(strings.Contains(msg, "model") && (strings.Contains(msg, "isn't included in") || strings.Contains(msg, "is not included in"))) ||
		// "The model `x` does not exist" 这类措辞只有和 model 同时出现才算数：
		// 单独的 "does not exist" 会把 "session does not exist" 之类的无关 404 一起误伤。
		(strings.Contains(msg, "does not exist") && strings.Contains(msg, "model")) ||
		strings.Contains(msg, "cannot fetch token")
}

// IsUpstreamGatewayModelDisabled 判定上游中继网关报告的模型被禁用/暂不可用（如 "disabled on this gateway"）。
// 这属于网关侧策略或临时路由状态，触发重试与按模型熔断冷却，但不得触发不可逆的自动禁用。
//
// 俄语措辞来自渠道 #425（2026-11-28 生产实测）：glm-5.3-flash 返回
// 400「Модель glm-5.3-flash сейчас недоступна」，一天数十次；400 不在默认重试状态码内，
// 未识别时直接回给客户端。要求同时出现「модель」，避免误伤其它「недоступн*」措辞。
//
// 生产实测（2026-12-05 渠道 #401 coarena.ai）：上游返回 HTTP 400 + 结构化 code
// `model_off`，报文 "MiniMax M3.1 Flash (minimax-m3-1-flash) is turned off on the
// Coarena Model API right now. Pick another model ... or try again later."。
// 旧分类器全漏，400 落在 status_not_retryable 直接打给客户端；而同一模型在
// #330 等渠道当时持续成功——必须换渠道重试。措辞含 "try again later" 说明
// 可能临时下架，故归入本判据（换渠道重试 + 模型级冷却，绝不不可逆自动禁用）。
func IsUpstreamGatewayModelDisabled(err *types.NewAPIError) bool {
	if err == nil {
		return false
	}
	if strings.EqualFold(string(err.GetErrorCode()), "model_off") ||
		strings.Contains(strings.ToLower(relayErrorCodeString(err.RelayError)), "model_off") {
		return true
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "is turned off on the") ||
		strings.Contains(msg, "model_off") ||
		strings.Contains(msg, "disabled on this gateway") ||
		strings.Contains(msg, "model is disabled") ||
		strings.Contains(msg, "model_is_disabled") ||
		strings.Contains(msg, "model is not available") ||
		strings.Contains(msg, "model not available") ||
		strings.Contains(msg, "resourcepoolnomatchingbinding") ||
		strings.Contains(msg, "resource pool no matching binding") ||
		(strings.Contains(msg, "model") && (strings.Contains(msg, "is not available for this group") || strings.Contains(msg, "not available for this group"))) ||
		(strings.Contains(msg, "model") && strings.Contains(msg, "is not supported when using")) ||
		((strings.Contains(msg, "plan") || strings.Contains(msg, "account serves")) && strings.Contains(msg, "is not among them")) ||
		(strings.Contains(msg, "модель") &&
			(strings.Contains(msg, "недоступна") || strings.Contains(msg, "недоступен")))
}

// IsRoutingExhaustedError 判断「选不出渠道」这一类**路由池状态**，而不是
// 「这条凭据没有这个模型」。
//
// 两者都表现为 503、都可能带上 model 字样，但因果完全相反：
//
//   - 上游说没有该模型 → 凭据级、确定性、不会自愈 → 该禁用（IsUpstreamModelUnavailableError）
//   - 池子里此刻没有能服务该模型的渠道 → 渠道可能只是被熔断/自动禁用/过载，
//     过一会儿就回来 → **绝不能禁用**
//
// 文本上两者高度相似，所以这里必须显式识别并显式排除，不能指望
// IsUpstreamModelUnavailableError 的白名单「恰好」漏掉它 —— 那是把安全
// 建立在子串巧合上：任何人日后往那张表里补一条 "no available channel"，
// 就会把一条 85% 可用的渠道整条摘掉，而线上不会有任何报错。
//
// 生产实测 #144（cpa-kuaipao）：40 分钟成功 39 次、失败 7 次，失败全是
// "No available channel for model glm-5.3-flash under group codex (distributor)"。
// 该措辞来自 new-api 家族自己的 distributor 模板（i18n/locales/en.yaml 的
// distributor.no_available_channel），本网关与上游 CPA 用的是同一句，
// 所以文本匹配对两者都成立。
func isRoutingExhaustedCode(code string) bool {
	switch strings.ToLower(strings.TrimSpace(code)) {
	case "get_channel_failed", "no_healthy_account", "all_channels_disabled":
		return true
	}
	return false
}

func IsRoutingExhaustedError(err *types.NewAPIError) bool {
	if err == nil {
		return false
	}
	// 机器可读码优先：本网关自己产出的这一类现在带 no_available_channel；
	// 部分上游中转站路由耗尽/无健康账号/全渠道暂时禁用时返回 get_channel_failed / no_healthy_account / all_channels_disabled。
	if err.GetErrorCode() == types.ErrorCodeNoAvailableChannel ||
		isRoutingExhaustedCode(string(err.GetErrorCode())) ||
		isRoutingExhaustedCode(relayErrorCodeString(err.RelayError)) {
		return true
	}
	// 上游透传的同款措辞（上游也是 new-api/One-API 家族），此时 error_code 由上游决定、
	// 未必是本码，只能回退到文本。中文上游走 zh-CN / zh-TW 模板或旧版
	// 「当前分组 X 下对于模型 Y 无可用渠道」，只认英文会把它们当成渠道故障禁用。
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "no available channel for model") ||
		strings.Contains(msg, "no available model instance") ||
		strings.Contains(msg, "no channel is currently available") ||
		strings.Contains(msg, "no channels available") ||
		strings.Contains(msg, "no channel available") ||
		strings.Contains(msg, "无可用渠道") ||
		strings.Contains(msg, "無可用管道") ||
		strings.Contains(msg, "可用渠道不存在") ||
		strings.Contains(msg, "没有可用渠道") ||
		strings.Contains(msg, "暂无可用渠道") ||
		strings.Contains(msg, "no_healthy_account") ||
		strings.Contains(msg, "all_channels_disabled") ||
		strings.Contains(msg, "all accounts are temporarily unavailable") ||
		strings.Contains(msg, "temporarily unroutable") ||
		isUpstreamRetrySummaryWrapper(msg)
}

// BreakerScope 一次上游失效的熔断范围。
type BreakerScope int

const (
	// ScopeChannel 熔整个渠道：该渠道的全部模型一起退出轮转。
	ScopeChannel BreakerScope = iota
	// ScopeModel 只熔 (该渠道, 该模型) 这一对，同渠道其它模型照常。
	ScopeModel
)

func (s BreakerScope) String() string {
	if s == ScopeChannel {
		return "channel"
	}
	return "model"
}

// BreakerScopeOf 判定一次上游失败该熔多大范围。
//
// **v29.14 起恒为 ScopeModel：熔断一律按 (渠道, 模型) 粒度。**
//
// 决策依据是生产数据。v29.11 把「模型级不可用」判据搬到了本函数最前面，
// 但 controller/relay.go 里 5 个分支绕过了本函数直接 `TripBreaker(id, "")`
// 硬编码渠道级，其中就包括中继代理异常那条 —— 而它认的关键词里恰好包含
// `no available channel for model`。结果判据在这条路径上从未生效：
// 2026-10-02 全天 257 次熔断里 33 次、当天 17:40 之后的窗口 11 次里有 6 次，
// 都是「上游这个模型没有渠道」被判成账号级故障，把该渠道其余模型一起熔掉。
//
// 为什么敢全改：账号级失效并不靠熔断兜底。401 / 额度耗尽 / 关键词命中走的是
// **自动下线**那条路（`AutomaticDisableChannelEnabled`，已在线上为 true），
// 渠道照样整体退出轮转；熔断只负责「快速绕开」，不需要承担账号级语义。
// 代价是系统性故障收敛慢 N 步（每个模型各自累计到阈值、各自升级退避），
// 终点相同，且 `inflight` 并发计数始终在渠道级，不受影响。
func BreakerScopeOf(err *types.NewAPIError) BreakerScope {
	// 保留入参与函数形状：调用点与测试都按它取范围，将来若要恢复分级
	// 只需改这里，不必再动 controller/relay.go 的调用结构。
	_ = err
	return ScopeModel
}

// EffectiveModelName 把「错误分类」与「熔断粒度开关」合成出**实际会被熔断的
// 模型名**：返回空串表示这次熔断落在渠道级。
//
// 存在的理由是 v29.11 上线后从生产日志里读出来的一个假象：日志标签原本直接
// 用 BreakerScopeOf 的分类，于是开关关闭（per_model=false，键折叠回渠道级）
// 时仍然打出「渠道 #140 [deepseek-v4-flash] 已立即熔断」——而那一刻被熔的
// 其实是**整个渠道**。熔断范围一旦打错，凌晨对账会把「这个模型有问题」当成
// 结论去查，而真相是整个渠道挂了；反过来真按模型去处置也会打空。
// 日志是排障的一手证据，不能比实际行为更聪明。
//
// 唯一的真相源必须和 scopeKey（tracker.go）同源，否则标签和状态机各说各话。
func EffectiveModelName(channelID int, originModel string, err *types.NewAPIError) string {
	if channelID <= 0 || originModel == "" {
		return ""
	}
	if BreakerScopeOf(err) == ScopeChannel {
		return ""
	}
	// 与 scopeKey 用同一个判定：开关关闭时键折叠为渠道级，标签也必须说渠道级。
	if !GetPolicy().Resolve(channelID).Breaker.PerModelOrDefault() {
		return ""
	}
	return originModel
}

// SiblingModelsFromMapping 返回与 model 映射到**同一上游模型**的其它客户端模型名。
//
// 背景：熔断键只能用客户端请求名（读侧只知道这个名字，model_mapping 多对一
// 无法反推）。代价是上游模型 X 坏了，映射到 X 的客户端模型 A、B 各自要独立
// 累计到阈值才熔断，A、B 互不感知，收敛慢一倍。
//
// 这里在**写侧**把同源的兄弟一并熔断：读侧一行都不用改，热路径零成本。
// 判据是「映射到同一个上游名」，所以 A→X-thinking、B→X-search 这种被 adaptor
// 二次改名的兄弟不会被误并（mapping 里存的是改名前的值）。
func SiblingModelsFromMapping(mappingJSON, model string) []string {
	if model == "" || mappingJSON == "" {
		return nil
	}
	var mapping map[string]string
	if err := json.Unmarshal([]byte(mappingJSON), &mapping); err != nil || len(mapping) == 0 {
		return nil
	}
	// 未出现在映射表里的模型按原样透传，上游名就是它自己。
	upstream, ok := mapping[model]
	if !ok || upstream == "" {
		upstream = model
	}
	siblings := make([]string, 0, len(mapping))
	for client, up := range mapping {
		if client != model && up == upstream {
			siblings = append(siblings, client)
		}
	}
	sort.Strings(siblings)
	return siblings
}

// ParseSelfHealingQuotaReset 从自愈型额度耗尽错误文案中解析「额度重置时间点」。
//
// 已知上游措辞（生产实测）：
//   - 渠道 #394 joystar: "The limit resets at 00:00 Moscow time."（莫斯科 UTC+3）
//   - 渠道 #374 1tim:   "明天凌晨0点自动重置"（上海 UTC+8）
//
// 解析成功返回对应时区的下一个重置时刻；解析不出（文案漂移、新上游措辞）
// 返回 false，由调用方退避到固定冷却时长。解析刻意保守：只认已见过的两种
// 措辞模式，宽泛匹配会把 #121「额度已用完或并发已满」这类瞬时/并发混排
// 文案误判成日限型，让并发耗尽的渠道被错误冷却数小时。
func ParseSelfHealingQuotaReset(err *types.NewAPIError, now time.Time) (time.Time, bool) {
	if err == nil {
		return time.Time{}, false
	}
	msg := err.Error()
	// 措辞 A0："resets at YYYY-MM-DD HH:MM UTC" / "UTC+8"（如 #42 2026-12-13 实测）。
	// 带具体日期时直接按对应日历解析，并校验合法性与 7 天合理窗口，不回落日循环分支。
	if m := resetAtDatedRe.FindStringSubmatch(msg); m != nil {
		loc, ok := parseResetTimezone(m[3])
		if !ok {
			return time.Time{}, false
		}
		var y, mo, d, hour, minute int
		if n, serr := fmt.Sscanf(m[1]+" "+m[2], "%d-%d-%d %d:%d", &y, &mo, &d, &hour, &minute); serr != nil || n != 5 {
			return time.Time{}, false
		}
		if mo < 1 || mo > 12 || d < 1 || d > 31 || hour < 0 || hour > 23 || minute < 0 || minute > 59 {
			return time.Time{}, false
		}
		target := time.Date(y, time.Month(mo), d, hour, minute, 0, 0, loc)
		if target.Year() != y || int(target.Month()) != mo || target.Day() != d {
			return time.Time{}, false
		}
		if !target.After(now) || target.Sub(now) > 7*24*time.Hour {
			return time.Time{}, false
		}
		return target, true
	}
	// 措辞 A："resets at HH:MM <City> time" / "reset at HH:MM UTC" / "UTC+8" —— 城市名或显式 UTC/GMT 偏移映射。
	if m := resetAtRe.FindStringSubmatch(msg); m != nil {
		if loc, ok := parseResetTimezone(m[2]); ok {
			var hour, minute int
			if n, serr := fmt.Sscanf(m[1], "%d:%d", &hour, &minute); serr != nil || n != 2 || hour < 0 || hour > 23 || minute < 0 || minute > 59 {
				return time.Time{}, false
			}
			return nextDailyTime(now, loc, hour, minute, true), true
		}
		return time.Time{}, false
	}
	// 措辞 B：中文「(明天|明日)?凌晨?X点...重置」—— 上海时区。
	if m := resetCNRe.FindStringSubmatch(msg); m != nil && strings.Contains(msg, "重置") {
		hour := 0
		if m[2] != "" {
			if n, serr := fmt.Sscanf(m[2], "%d", &hour); serr != nil || n != 1 || hour < 0 || hour > 23 {
				return time.Time{}, false
			}
		}
		return nextDailyTime(now, shanghaiLoc(), hour, 0, m[1] == ""), true
	}
	return time.Time{}, false
}

var (
	// "resets at 2026-12-13 16:00 UTC" / "resets at 2026-12-14 00:00 UTC+8" / "resets at 2026-12-13 00:00 Shanghai time"
	resetAtDatedRe = regexp.MustCompile(`(?i)resets?\s+at\s+(\d{4}-\d{2}-\d{2})\s+(\d{1,2}:\d{2})(?::\d{2})?\s+([A-Za-z]+(?:[+-][0-9:]+)?)(?:\s+time)?(?:$|\s|[.,;!?'")\]}，。；！？）】])`)
	// "resets at 00:00 Moscow time" / "reset at 05:00 UTC" / "resets at 00:00 UTC+8" 等。
	resetAtRe = regexp.MustCompile(`(?i)resets?\s+at\s+(\d{1,2}:\d{2})(?::\d{2})?\s+([A-Za-z]+(?:[+-][0-9:]+)?)(?:\s+time)?(?:$|\s|[.,;!?'")\]}，。；！？）】])`)
	// "明天凌晨0点自动重置" / "明天0点重置" / "凌晨3点自动重置"。
	resetCNRe = regexp.MustCompile(`(明天|明日)?凌晨?(\d{1,2})?点[^。]{0,20}重置`)
)

// parseResetTimezone 解析配额重置文案里的时区 token（城市名、UTC/GMT 或显式 UTC/GMT±HH[:MM] 偏移）。
// 对带偏移的写法仅放行 UTC/GMT 基础标识并严格校验 [-12:00, +14:00]，避免正则截断或非法偏移误落 UTC。
func parseResetTimezone(token string) (*time.Location, bool) {
	lower := strings.ToLower(strings.TrimSpace(token))
	if lower == "" {
		return nil, false
	}
	if loc, ok := resetCityTZ[lower]; ok {
		return loc, true
	}
	signIdx := strings.IndexAny(lower, "+-")
	if signIdx <= 0 {
		return nil, false
	}
	base := lower[:signIdx]
	if base != "utc" && base != "gmt" {
		return nil, false
	}
	sign := 1
	if lower[signIdx] == '-' {
		sign = -1
	}
	off := lower[signIdx+1:]
	if off == "" {
		return nil, false
	}
	var hours, mins int
	if hPart, mPart, hasColon := strings.Cut(off, ":"); hasColon {
		if len(hPart) < 1 || len(hPart) > 2 || len(mPart) != 2 {
			return nil, false
		}
		h, errH := strconv.Atoi(hPart)
		m, errM := strconv.Atoi(mPart)
		if errH != nil || errM != nil || h < 0 || m < 0 || m > 59 {
			return nil, false
		}
		hours, mins = h, m
	} else {
		if len(off) < 1 || len(off) > 2 {
			return nil, false
		}
		h, errH := strconv.Atoi(off)
		if errH != nil || h < 0 {
			return nil, false
		}
		hours = h
	}
	offsetSec := sign * (hours*3600 + mins*60)
	if offsetSec < -12*3600 || offsetSec > 14*3600 {
		return nil, false
	}
	return time.FixedZone(strings.ToUpper(lower), offsetSec), true
}

// resetCityTZ 错误文案里出现过的城市名 → IANA 时区。新上游出现新城市时在此登记。
var resetCityTZ = map[string]*time.Location{
	"moscow":   mustLoc("Europe/Moscow"),
	"utc":      time.UTC,
	"gmt":      time.UTC,
	"shanghai": shanghaiLoc(),
	"beijing":  shanghaiLoc(),
}

func shanghaiLoc() *time.Location {
	loc, _ := time.LoadLocation("Asia/Shanghai")
	if loc == nil {
		loc = time.FixedZone("CST", 8*3600)
	}
	return loc
}

func mustLoc(name string) *time.Location {
	loc, err := time.LoadLocation(name)
	if err != nil {
		return time.UTC
	}
	return loc
}

// nextDailyTime 返回 loc 时区下 now 之后的下一个 daily hour:minute 时刻。
// 当 allowSkewGrace 为 true 且刚过重置时刻 5 分钟内（上游时钟微小偏差）时短避让 2 分钟，避免误睡 24 小时；
// 带明确"明天/明日"前缀的文案传入 allowSkewGrace=false，直接顺延至次日。
func nextDailyTime(now time.Time, loc *time.Location, hour, minute int, allowSkewGrace bool) time.Time {
	local := now.In(loc)
	end := time.Date(local.Year(), local.Month(), local.Day(), hour, minute, 0, 0, loc)
	if local.Before(end) {
		return end
	}
	if allowSkewGrace && local.Before(end.Add(5*time.Minute)) {
		return now.In(loc).Add(2 * time.Minute)
	}
	return end.Add(24 * time.Hour)
}
