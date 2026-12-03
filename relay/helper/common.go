package helper

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/dengyie/apihub/common"
	"github.com/dengyie/apihub/logger"
	"github.com/dengyie/apihub/relaykit/dto"
	"github.com/dengyie/apihub/relaykit/types"

	"github.com/gin-gonic/gin"
	"github.com/gorilla/websocket"
)

func FlushWriter(c *gin.Context) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("flush panic recovered: %v", r)
		}
	}()

	if c == nil || c.Writer == nil {
		return nil
	}

	if requestContextDone(c) {
		return fmt.Errorf("request context done: %w", c.Request.Context().Err())
	}

	flusher, ok := c.Writer.(http.Flusher)
	if !ok {
		return errors.New("streaming error: flusher not found")
	}

	flusher.Flush()
	return nil
}

func requestContextDone(c *gin.Context) bool {
	return c != nil && c.Request != nil && c.Request.Context().Err() != nil
}

func SetEventStreamHeaders(c *gin.Context) {
	// 检查是否已经设置过头部
	if _, exists := c.Get("event_stream_headers_set"); exists {
		return
	}

	// 设置标志，表示头部已经设置过
	c.Set("event_stream_headers_set", true)

	c.Writer.Header().Set("Content-Type", "text/event-stream")
	c.Writer.Header().Set("Cache-Control", "no-cache")
	c.Writer.Header().Set("Connection", "keep-alive")
	c.Writer.Header().Set("Transfer-Encoding", "chunked")
	c.Writer.Header().Set("X-Accel-Buffering", "no")
}

func ClaudeData(c *gin.Context, resp dto.ClaudeResponse) error {
	if requestContextDone(c) {
		return nil
	}

	jsonData, err := common.Marshal(resp)
	if err != nil {
		common.SysError("error marshalling stream response: " + err.Error())
	} else {
		c.Render(-1, common.CustomEvent{Data: fmt.Sprintf("event: %s\n", resp.Type)})
		c.Render(-1, common.CustomEvent{Data: "data: " + string(jsonData)})
	}
	_ = FlushWriter(c)
	return nil
}

func ClaudeChunkData(c *gin.Context, resp dto.ClaudeResponse, data string) {
	if requestContextDone(c) {
		return
	}

	c.Render(-1, common.CustomEvent{Data: fmt.Sprintf("event: %s\n", resp.Type)})
	c.Render(-1, common.CustomEvent{Data: fmt.Sprintf("data: %s\n", data)})
	_ = FlushWriter(c)
}

func ResponseChunkData(c *gin.Context, resp dto.ResponsesStreamResponse, data string) error {
	if requestContextDone(c) {
		return fmt.Errorf("request context done: %w", c.Request.Context().Err())
	}

	c.Render(-1, common.CustomEvent{Data: fmt.Sprintf("event: %s\n", resp.Type)})
	c.Render(-1, common.CustomEvent{Data: fmt.Sprintf("data: %s", data)})
	return FlushWriter(c)
}

func StringData(c *gin.Context, str string) error {
	if c == nil || c.Writer == nil {
		return errors.New("context or writer is nil")
	}

	if requestContextDone(c) {
		return fmt.Errorf("request context done: %w", c.Request.Context().Err())
	}

	c.Render(-1, common.CustomEvent{Data: "data: " + str})
	return FlushWriter(c)
}

func PingData(c *gin.Context) error {
	if c == nil || c.Writer == nil {
		return errors.New("context or writer is nil")
	}

	if requestContextDone(c) {
		return fmt.Errorf("request context done: %w", c.Request.Context().Err())
	}

	if _, err := c.Writer.Write([]byte(": PING\n\n")); err != nil {
		return fmt.Errorf("write ping data failed: %w", err)
	}
	return FlushWriter(c)
}

func ObjectData(c *gin.Context, object any) error {
	if object == nil {
		return errors.New("object is nil")
	}
	jsonData, err := common.Marshal(object)
	if err != nil {
		return fmt.Errorf("error marshalling object: %w", err)
	}
	return StringData(c, string(jsonData))
}

func Done(c *gin.Context) {
	_ = StringData(c, "[DONE]")
}

func WssString(c *gin.Context, ws *websocket.Conn, str string) error {
	if ws == nil {
		logger.LogError(c, "websocket connection is nil")
		return errors.New("websocket connection is nil")
	}
	//common.LogInfo(c, fmt.Sprintf("sending message: %s", str))
	return ws.WriteMessage(1, []byte(str))
}

func WssObject(c *gin.Context, ws *websocket.Conn, object any) error {
	jsonData, err := common.Marshal(object)
	if err != nil {
		return fmt.Errorf("error marshalling object: %w", err)
	}
	if ws == nil {
		logger.LogError(c, "websocket connection is nil")
		return errors.New("websocket connection is nil")
	}
	//common.LogInfo(c, fmt.Sprintf("sending message: %s", jsonData))
	return ws.WriteMessage(1, jsonData)
}

func WssError(c *gin.Context, ws *websocket.Conn, openaiError types.OpenAIError) {
	if ws == nil {
		return
	}
	errorObj := &dto.RealtimeEvent{
		Type:    "error",
		EventId: GetLocalRealtimeID(c),
		Error:   &openaiError,
	}
	_ = WssObject(c, ws, errorObj)
}

func GetResponseID(c *gin.Context) string {
	logID := c.GetString(common.RequestIdKey)
	return fmt.Sprintf("chatcmpl-%s", logID)
}

func GetLocalRealtimeID(c *gin.Context) string {
	logID := c.GetString(common.RequestIdKey)
	return fmt.Sprintf("evt_%s", logID)
}

func GenerateStartEmptyResponse(id string, createAt int64, model string, systemFingerprint *string) *dto.ChatCompletionsStreamResponse {
	return &dto.ChatCompletionsStreamResponse{
		Id:                id,
		Object:            "chat.completion.chunk",
		Created:           createAt,
		Model:             model,
		SystemFingerprint: systemFingerprint,
		Choices: []dto.ChatCompletionsStreamResponseChoice{
			{
				Delta: dto.ChatCompletionsStreamResponseChoiceDelta{
					Role:    "assistant",
					Content: common.GetPointer(""),
				},
			},
		},
	}
}

func GenerateStopResponse(id string, createAt int64, model string, finishReason string) *dto.ChatCompletionsStreamResponse {
	return &dto.ChatCompletionsStreamResponse{
		Id:                id,
		Object:            "chat.completion.chunk",
		Created:           createAt,
		Model:             model,
		SystemFingerprint: nil,
		Choices: []dto.ChatCompletionsStreamResponseChoice{
			{
				FinishReason: &finishReason,
			},
		},
	}
}

func GenerateFinalUsageResponse(id string, createAt int64, model string, usage dto.Usage) *dto.ChatCompletionsStreamResponse {
	return &dto.ChatCompletionsStreamResponse{
		Id:                id,
		Object:            "chat.completion.chunk",
		Created:           createAt,
		Model:             model,
		SystemFingerprint: nil,
		Choices:           make([]dto.ChatCompletionsStreamResponseChoice, 0),
		Usage:             &usage,
	}
}

// anthropicHeartbeatEventTypes 是 Anthropic Messages SSE 里只承载保活语义、
// 不含任何内容的纯心跳事件类型。
var anthropicHeartbeatEventTypes = map[string]struct{}{
	"ping": {},
}

// IsAnthropicHeartbeatFrame 判定 data 是否为 Anthropic 协议的裸心跳帧
// （`{"type":"ping"}`）。部分 OpenAI 兼容上游其实是 Anthropic wire 协议的薄封装，
// 会把上游保活心跳原样混进本就是 OpenAI 形状的流里。
//
// 这类帧必须当空帧丢弃，不能透传：chat.completions 客户端（ZCode / Vercel AI SDK）
// 对每个 data 帧都按「choices 数组 or error 对象」的联合类型严格校验，第三种形状
// 会直接让整个 Turn 失败且不可重试：
//
//	Type validation failed: Value: {"type":"ping"} ... invalid_union
//
// 匹配刻意收窄：只认「JSON 对象 + 顶层 type 命中 Anthropic 心跳事件」的帧。
// Responses / Realtime / Images 同样是 typed-event 协议，用「没有 choices 就当心跳」
// 的宽判据会把它们自己的生命周期帧一并吞掉。
func IsAnthropicHeartbeatFrame(data string) bool {
	trimmed := strings.TrimSpace(data)
	if len(trimmed) < 2 || trimmed[0] != '{' || trimmed[len(trimmed)-1] != '}' {
		return false
	}
	// 廉价前置门：只有真正提到 ping 的帧才值得反序列化。
	if !strings.Contains(trimmed, `"ping"`) {
		return false
	}
	var frame struct {
		Type string `json:"type"`
	}
	if err := common.UnmarshalJsonStr(trimmed, &frame); err != nil {
		return false
	}
	_, heartbeat := anthropicHeartbeatEventTypes[frame.Type]
	return heartbeat
}

// IsEmptyStreamFrame detects whether an SSE data chunk carries zero useful information
// (e.g. keep-alive frames, empty objects "{}", empty choices "[]", or zero-valued Go structs
// `{"id":"","object":"","created":0,"model":"","system_fingerprint":null,"choices":null,"usage":null}`).
//
// Suppressing these empty frames prevents committing the HTTP response with invalid schema
// chunks, and allows StreamScannerHandler to detect real empty streams and trigger load balancer failover.
func IsEmptyStreamFrame(data string) bool {
	trimmed := strings.TrimSpace(data)
	if trimmed == "" {
		return true
	}
	if (strings.HasPrefix(trimmed, "{") && strings.HasSuffix(trimmed, "}")) ||
		(strings.HasPrefix(trimmed, "[") && strings.HasSuffix(trimmed, "]")) {
		if strings.TrimSpace(trimmed[1:len(trimmed)-1]) == "" {
			return true
		}
	}
	if trimmed == "[DONE]" {
		return false
	}
	if !strings.HasPrefix(trimmed, "{") || !strings.HasSuffix(trimmed, "}") {
		return false
	}

	// 1. Error chunks must never be treated as empty
	if strings.Contains(trimmed, `"error"`) {
		return false
	}

	// 2. Usage chunks must never be treated as empty (needed for token tracking and stream_options)
	if strings.Contains(trimmed, `"prompt_tokens"`) ||
		strings.Contains(trimmed, `"total_tokens"`) ||
		strings.Contains(trimmed, `"completion_tokens"`) ||
		strings.Contains(trimmed, `"input_tokens"`) ||
		strings.Contains(trimmed, `"output_tokens"`) {
		return false
	}

	// 3. Anthropic 保活心跳：对 chat.completions 客户端来说既不是内容也不是错误，
	//    透传会击穿其联合类型校验（见 IsAnthropicHeartbeatFrame）。必须在下面
	//    「含 type 即视为 typed event」的宽豁免之前拦下。
	if IsAnthropicHeartbeatFrame(trimmed) {
		return true
	}

	// 4. Typed event streams (OpenAI Responses API, Claude SSE, Realtime, Images)
	if strings.Contains(trimmed, `"type"`) {
		return false
	}

	// 5. OpenAI Chat Completions choices handling
	if strings.Contains(trimmed, `"choices"`) {
		// Case A: choices is explicitly null or empty array
		if strings.Contains(trimmed, `"choices":null`) || strings.Contains(trimmed, `"choices": null`) ||
			strings.Contains(trimmed, `"choices":[]`) || strings.Contains(trimmed, `"choices": []`) {
			return true
		}

		// Case B: choices is present, check if it carries any substantive delta or finish_reason.
		// 白名单必须是「真实承载内容的字段」而非「碰巧认识的字段」：OpenAI 官方流式 delta 还有
		// refusal（拒答文本）、audio（语音转写）、annotations（引用标注），漏掉任何一个都会把
		// 真实内容帧判成空帧，触发误换渠道甚至误熔断。新增官方 delta 字段时必须同步补录到这里。
		if strings.Contains(trimmed, `"role"`) ||
			strings.Contains(trimmed, `"tool_calls"`) ||
			strings.Contains(trimmed, `"function_call"`) ||
			hasNonEmptyField(trimmed, "content") ||
			hasNonEmptyField(trimmed, "reasoning_content") ||
			hasNonEmptyField(trimmed, "reasoning") ||
			hasNonEmptyField(trimmed, "thinking") ||
			hasNonEmptyField(trimmed, "text") ||
			hasNonEmptyField(trimmed, "finish_reason") ||
			hasNonEmptyField(trimmed, "refusal") ||
			hasNonEmptyField(trimmed, "audio") ||
			hasNonEmptyField(trimmed, "annotations") {
			return false
		}

		// choices is present but has empty delta and null/empty finish_reason -> empty frame!
		return true
	}

	// 6. If it does not have choices, but has other content/metadata indicators:
	if strings.Contains(trimmed, `"candidates"`) ||
		strings.Contains(trimmed, `"parts"`) ||
		hasNonEmptyField(trimmed, "text") ||
		hasNonEmptyField(trimmed, "delta") {
		return false
	}

	return false
}

// UpstreamSentinelIDMarkerIP / UpstreamSentinelIDMarkerKey 是已实证的上游反滥用
// 哨兵 id 标记（免费池对探针返回 200 + 固定文案的伪正常回复）：freeipblk = IP 级
// 临时限制，freeblock = 客户端指纹级拦截。上游反滥用哨兵与上游错误帧同理——它是
// 一次注定失败的尝试，绝不能作为可见内容下发（提交 200 后换渠道对客户端不可见）。
// 帧分类（可见性/扣留）与 relay/channel/openai 的哨兵终止共用这三个常量，
// 两处各抄一份字面量必然漂移。
const (
	UpstreamSentinelIDMarkerIP  = "freeipblk"
	UpstreamSentinelIDMarkerKey = "freeblock"
	UpstreamSentinelContentMark = "已被临时限制访问"
)

// sentinelFrameIDHit 判断数据帧顶层 id 是否命中哨兵标记。只信 id 精确标记：
// 正文匹配误伤面太大（模型输出讨论网络限制的正常内容会被误杀）。
//
// 先用子串预筛再解 JSON：哨兵帧在总流量里是噪声级，若每帧都解一遍 id，
// 已提交长流（推理回显、图片 base64）会白白付一次 JSON 解析。
func sentinelFrameIDHit(data string) bool {
	if !strings.Contains(data, UpstreamSentinelIDMarkerIP) &&
		!strings.Contains(data, UpstreamSentinelIDMarkerKey) {
		return false
	}
	var probe struct {
		ID string `json:"id"`
	}
	if err := common.UnmarshalJsonStr(data, &probe); err != nil {
		return false
	}
	return strings.Contains(probe.ID, UpstreamSentinelIDMarkerIP) ||
		strings.Contains(probe.ID, UpstreamSentinelIDMarkerKey)
}

// IsSentinelFrame 判断一帧 SSE data 是否为上游反滥用哨兵帧（id 含 freeipblk/
// freeblock）。命中帧携带的「拦截文案」不是答案：扣留判定把它当可扣留、可见性
// 判定把它当不可见，数据 handler 收到后负责终止流走换渠道重试。
func IsSentinelFrame(data string) bool {
	trimmed := strings.TrimSpace(data)
	if !strings.HasPrefix(trimmed, "{") || !strings.HasSuffix(trimmed, "}") {
		return false
	}
	return sentinelFrameIDHit(trimmed)
}

// FrameCarriesVisibleContent reports whether an SSE data frame carries payload
// the downstream user can actually see: assistant text, reasoning, tool calls,
// refusal/audio, or a finish marker. Structural frames — role-only deltas,
// typed lifecycle events such as message_start or messageStatus, usage-only
// frames — return false.
//
// The distinction matters for failover: a stream that dies after writing only
// structural frames has delivered nothing the client rendered, so the relay may
// keep the same SSE connection alive and retry the request on another channel.
// Treating those frames as delivered content is what turns a mid-stream break
// into a client-visible 502.
//
// Unknown shapes return true (conservative): a frame we cannot classify might be
// real content, and duplicating an answer is worse than losing one failover.
func FrameCarriesVisibleContent(data string) bool {
	trimmed := strings.TrimSpace(data)
	if trimmed == "" || trimmed == "[DONE]" {
		return false
	}
	if !strings.HasPrefix(trimmed, "{") || !strings.HasSuffix(trimmed, "}") {
		return true
	}

	// Error chunks carry a failure, not an answer; the handler turns them into
	// the attempt error instead of forwarding them downstream.
	if strings.Contains(trimmed, `"error"`) {
		return false
	}

	// 哨兵帧带「拦截文案」形态与普通 content delta 相同，但它是一次注定失败的
	// 尝试的失败证据，不是答案；判可见会让扣留提前放行提交 200。
	if sentinelFrameIDHit(trimmed) {
		return false
	}

	// OpenAI chat.completions: role-only and empty deltas are structural.
	if strings.Contains(trimmed, `"choices"`) {
		if strings.Contains(trimmed, `"choices":null`) || strings.Contains(trimmed, `"choices": null`) ||
			strings.Contains(trimmed, `"choices":[]`) || strings.Contains(trimmed, `"choices": []`) {
			return false
		}
		if strings.Contains(trimmed, `"tool_calls"`) || strings.Contains(trimmed, `"function_call"`) {
			return true
		}
		return frameHasVisiblePayload(trimmed, chatDeltaPayloadFields...)
	}

	// Gemini: content lives under candidates[].content.parts[].text.
	if strings.Contains(trimmed, `"candidates"`) {
		if strings.Contains(trimmed, `"functionCall"`) || strings.Contains(trimmed, `"inlineData"`) ||
			strings.Contains(trimmed, `"executableCode"`) {
			return true
		}
		return hasNonEmptyField(trimmed, "text")
	}

	// Typed event streams (Claude SSE, OpenAI Responses, Realtime, Images).
	if strings.Contains(trimmed, `"type"`) {
		if strings.Contains(trimmed, `"tool_calls"`) || strings.Contains(trimmed, `"function_call"`) ||
			strings.Contains(trimmed, `"tool_use"`) || strings.Contains(trimmed, `"functionCall"`) ||
			strings.Contains(trimmed, `"input_json_delta"`) {
			return true
		}
		// 生命周期事件按语义判定，不能套用通用载荷清单：Responses 的
		// response.created / response.in_progress 会回显请求配置
		// （`"text":{"format":…}`、`"reasoning":{"effort":…}`），这些字段非空
		// 却完全不是答案；套用清单会把「刚开流」判成「已交付内容」，反而让
		// 换渠道重试失去窗口。
		switch name := typedLifecycleEvent(trimmed); name {
		case "":
			// 非生命周期事件，继续走通用载荷判定。
		case "message_start":
			// 只有 assistant 预填真的带内容（content 非空数组）。
			return hasNonEmptyField(trimmed, "content")
		default:
			return false
		}
		// Claude 的 message_delta 是收尾事件（stop_reason / usage）。它被判为
		// 「可扣留」就说明它不带正文载荷，这里必须给出同一个答案：否则
		// 「可扣留 ⇒ 不可见」这条不变量被打破，被扣留的收尾帧会被算成已交付
		// 内容，既挡住透明重试，也让空回复无法清掉会话绑定。
		//
		// 先用子串预筛再解析顶层 type：这一步在每一帧上都会跑，不能让图片/音频
		// 那种数 MB 的分片也去整帧 JSON 解析。
		if strings.Contains(trimmed, `"message_delta"`) && typedFrameName(trimmed) == "message_delta" {
			return frameHasVisiblePayload(trimmed, "text", "thinking", "content")
		}
		return frameHasVisiblePayload(trimmed, visiblePayloadFields...)
	}

	// Usage-only frames are accounting metadata, not answer text.
	if strings.Contains(trimmed, `"prompt_tokens"`) || strings.Contains(trimmed, `"total_tokens"`) ||
		strings.Contains(trimmed, `"completion_tokens"`) || strings.Contains(trimmed, `"input_tokens"`) ||
		strings.Contains(trimmed, `"output_tokens"`) {
		return hasNonEmptyField(trimmed, "content") ||
			hasNonEmptyField(trimmed, "text") ||
			hasNonEmptyField(trimmed, "delta")
	}

	return true
}

// deliverFrameWithin 把一帧投进下游写入通道，返回 false 表示不该再投递：
// 流已取消、写入协程已退出、客户端已断开，或等待超过 timeout。
//
// timeout > 0 时给本次投递设上界。下游写阻塞（客户端读得慢）本质是背压，该等；
// 但「一次性连续放行数十帧扣留前缀」没有上界时，病态读速能把 scanner 协程钉住
// 数十分钟，过期放行与收尾一起停摆。
//
// clientDone 必须参与等待：慢客户端把 TCP 缓冲写满时，写入协程一直阻塞在写调用
// 里，stop 要等它返回才会关闭；只有客户端请求上下文能在客户端真的断开（写阻塞
// 最常见的成因）时立刻解开等待，不必耗满写超时。
func deliverFrameWithin(streamDone <-chan struct{}, stop <-chan bool, clientDone <-chan struct{}, out chan<- string, frame string, timeout time.Duration) bool {
	var deadlineC <-chan time.Time
	if timeout > 0 {
		timer := time.NewTimer(timeout)
		defer timer.Stop()
		deadlineC = timer.C
	}
	return deliverFrameWithinDeadline(streamDone, stop, clientDone, out, frame, deadlineC)
}

// deliverFrameWithinDeadline 与 deliverFrameWithin 判定相同，但上界由调用方提供
// 的定时器通道决定（nil 表示不设上界）。批量放行扣留前缀时整段共用一个 timer，
// 避免每帧一次 time.NewTimer 分配——256 帧上限放行曾是 256 次定时器分配。
func deliverFrameWithinDeadline(streamDone <-chan struct{}, stop <-chan bool, clientDone <-chan struct{}, out chan<- string, frame string, deadlineC <-chan time.Time) bool {
	select {
	case out <- frame:
		return true
	case <-streamDone:
		return false
	case <-stop:
		return false
	case <-clientDone:
		return false
	case <-deadlineC:
		return false
	}
}

// chatDeltaPayloadFields 是 OpenAI chat.completions delta 里承载内容的字段。
// 白名单必须是「真实承载内容的字段」而非「碰巧认识的字段」：漏掉任何一个都会把
// 真实内容帧判成空帧/结构帧，触发误换渠道甚至误熔断。新增官方 delta 字段时必须
// 同步补录到这里——可见性判定与扣留判定共用它，补一处即两处生效。
var chatDeltaPayloadFields = []string{
	"content", "reasoning_content", "reasoning", "thinking",
	"text", "finish_reason", "refusal", "audio", "annotations",
}

// visiblePayloadFields 是 typed event 里「承载正文」的字段清单。可见性判定与
// 扣留判定共用它：一旦两处各写一份，就必然漂移出「既被判为可扣留、又被判为
// 可见」的帧（Claude 的 message_delta 正是这样漏过一版的）。
var visiblePayloadFields = []string{
	"text", "delta", "content",
	"reasoning_content", "reasoning", "thinking",
	"refusal", "stop_reason", "finish_reason",
}

// lifecycleEventNames 是「只承载协议状态、不承载答案」的 typed 事件白名单。
// 可见性判定与扣留判定共用它，两边的语义才不会漂移。
var lifecycleEventNames = []string{
	"message_start", "message_stop", "content_block_stop", "ping",
	"response.created", "response.in_progress",
}

// typedLifecycleEvent 判断帧是否命中生命周期事件白名单，命中时返回事件名。
//
// 名字先做「带引号子串」预筛，只有帧里确实出现了某个事件名才去解析顶层 type：
// 图片/音频的数 MB base64 分片不该为此整帧 JSON 解析。子串命中但顶层 type 不是
// 它（例如正文里刚好写到 "ping"）时继续试下一个候选，最终按普通帧处理。
func typedLifecycleEvent(data string) string {
	for _, name := range lifecycleEventNames {
		if strings.Contains(data, `"`+name+`"`) && typedFrameName(data) == name {
			return name
		}
	}
	return ""
}

// frameHasVisiblePayload 报告帧里是否出现任一非空的正文载荷字段。
func frameHasVisiblePayload(data string, fields ...string) bool {
	for _, field := range fields {
		if hasNonEmptyField(data, field) {
			return true
		}
	}
	return false
}

// isMalformedJSONObjectFrame reports whether an SSE data frame starts a JSON
// object ('{') but is truncated or syntactically invalid JSON. Used before the
// first visible content commit so a truncated/malformed upstream chunk aborts
// without flushing held structural frames or locking response_committed.
func isMalformedJSONObjectFrame(data string) bool {
	trimmed := strings.TrimSpace(data)
	if !strings.HasPrefix(trimmed, "{") {
		return false
	}
	if !strings.HasSuffix(trimmed, "}") {
		return true
	}
	return !json.Valid([]byte(trimmed))
}

// FrameIsHoldablePrefix reports whether an SSE data frame may be held back
// until the first visible-content frame arrives, i.e. it provably carries no
// payload the client would render.
//
// This is the inverse direction of FrameCarriesVisibleContent and deliberately
// much narrower: holding a frame delays the HTTP 200 commit (that is the point),
// but mistakenly holding real output would withhold it. So only explicitly
// recognized structural shapes qualify:
//   - upstream error frames (failed attempts, never rendered as answers),
//   - OpenAI role-only / empty-choice / usage-only frames,
//   - a short whitelist of typed lifecycle events (message_start, ping, ...).
//
// Audio/image chunks and unrecognized typed events return false and are
// delivered immediately, exactly as before.
func FrameIsHoldablePrefix(data string) bool {
	trimmed := strings.TrimSpace(data)
	if trimmed == "" || trimmed == "[DONE]" {
		return true
	}
	if !strings.HasPrefix(trimmed, "{") || !strings.HasSuffix(trimmed, "}") {
		return false
	}
	if frameIsUpstreamError(trimmed) {
		return true
	}

	// 哨兵帧必须扣留：它是注定失败的尝试（上游指纹风控伪 200），放行即提交 200，
	// 换渠道重试对客户端不可见。数据 handler 检测到哨兵会终止流走换渠道。
	if sentinelFrameIDHit(trimmed) {
		return true
	}

	// OpenAI chat.completions：role-only / 空 delta / 空 choices 都是结构帧。
	if strings.Contains(trimmed, `"choices"`) {
		if strings.Contains(trimmed, `"choices":null`) || strings.Contains(trimmed, `"choices": null`) ||
			strings.Contains(trimmed, `"choices":[]`) || strings.Contains(trimmed, `"choices": []`) {
			return true
		}
		if strings.Contains(trimmed, `"tool_calls"`) || strings.Contains(trimmed, `"function_call"`) {
			return false
		}
		return !frameHasVisiblePayload(trimmed, chatDeltaPayloadFields...)
	}

	// usage-only 记账帧。
	if (strings.Contains(trimmed, `"prompt_tokens"`) || strings.Contains(trimmed, `"total_tokens"`) ||
		strings.Contains(trimmed, `"completion_tokens"`) || strings.Contains(trimmed, `"input_tokens"`) ||
		strings.Contains(trimmed, `"output_tokens"`)) &&
		!hasNonEmptyField(trimmed, "content") &&
		!hasNonEmptyField(trimmed, "text") &&
		!hasNonEmptyField(trimmed, "delta") &&
		!hasNonEmptyField(trimmed, "audio") &&
		!hasNonEmptyField(trimmed, "result") &&
		!hasNonEmptyField(trimmed, "partial_image_b64") {
		return true
	}

	// 明确无载荷的 typed 生命周期事件。其余 typed event（含音频/图片分片、
	// 未知事件）一律按「可能带载荷」处理，立即下发。
	//
	// 「*.done」类事件不扣留：response.output_item.done / content_part.done 携带
	// 的是已经成形的完整载荷（图片 base64、函数参数、正文），属于答案本身。
	// 「*.added / *_start」类事件形态两可，只有确认没有载荷字段时才扣留。
	if strings.Contains(trimmed, `"type"`) {
		if strings.Contains(trimmed, `"tool_use"`) || strings.Contains(trimmed, `"tool_calls"`) ||
			strings.Contains(trimmed, `"function_call"`) || strings.Contains(trimmed, `"functionCall"`) ||
			strings.Contains(trimmed, `"input_json_delta"`) || strings.Contains(trimmed, `"inlineData"`) {
			return false
		}
		switch name := typedLifecycleEvent(trimmed); name {
		case "":
			// 非生命周期事件，继续走通用载荷判定。
		case "message_start":
			// assistant 预填时 message_start 直接带 content：那是答案，不能扣留。
			return !hasNonEmptyField(trimmed, "content")
		default:
			// 其余生命周期事件（message_stop / content_block_stop / ping /
			// response.created / response.in_progress）只承载协议状态。
			// 它们的 text/reasoning 字段是配置回显（如 Responses 的
			// text.format、reasoning.effort），不是答案，出现也不影响扣留。
			return true
		}
		switch typedFrameName(trimmed) {
		case "message_delta":
			// 收尾帧正常只带 stop_reason/usage；带正文载荷的不扣留。
			return !frameHasVisiblePayload(trimmed, "text", "thinking", "content")
		case "content_block_start", "response.output_item.added", "response.content_part.added":
			// 除通用可见载荷外，这一批事件还可能内联原始载荷（工具参数、图片
			// base64、音频、函数返回），出现即属于答案本身，不能扣留。
			return !frameHasVisiblePayload(trimmed, visiblePayloadFields...) &&
				!hasNonEmptyField(trimmed, "arguments") &&
				!hasNonEmptyField(trimmed, "result") &&
				!hasNonEmptyField(trimmed, "data") &&
				!hasNonEmptyField(trimmed, "partial_image_b64") &&
				!hasNonEmptyField(trimmed, "audio")
		}
		return false
	}
	return false
}

// frameIsUpstreamError 判断数据帧是否为上游错误信封（{"error":{...}} 或
// {"error":"..."}）。错误帧不携带答案，文本类中继会把它当作本次尝试失败。
func frameIsUpstreamError(data string) bool {
	var probe struct {
		Error any `json:"error"`
	}
	if err := common.UnmarshalJsonStr(data, &probe); err != nil {
		return false
	}
	switch v := probe.Error.(type) {
	case nil:
		return false
	case map[string]any:
		return len(v) > 0
	case string:
		return strings.TrimSpace(v) != ""
	default:
		return true
	}
}

// typedFrameName 取数据帧顶层的 "type" 字段值；取不到返回空串。
//
// 必须走 JSON 解析而不是找第一个 `"type"` 子串：嵌套对象里先出现的 `"type"`
// （例如 `{"message":{"type":"message"},"type":"message_start"}` 或
// `{"index":0,"content_block":{"type":"text"}}`）会让子串法返回内层类型，
// 于是本应扣留的结构帧被判成「未知形态」立即下发、提前提交 HTTP 200，
// 扣留保护在这种序列化下静默失效（失败方向是静默，不是报错，最难发现）。
//
// 解析失败或 type 不是非空字符串时返回空串，调用方按「未知形态」处理
// （立即下发，fail-open），与扣留判定「只扣明确无载荷的帧」一致。
func typedFrameName(data string) string {
	var probe struct {
		Type string `json:"type"`
	}
	if err := common.UnmarshalJsonStr(data, &probe); err != nil {
		return ""
	}
	return probe.Type
}

func hasNonEmptyField(data string, field string) bool {
	target := `"` + field + `"`
	idx := strings.Index(data, target)
	for idx != -1 {
		tail := data[idx+len(target):]
		colon := strings.IndexByte(tail, ':')
		if colon != -1 {
			val := strings.TrimLeft(tail[colon+1:], " \t\r\n")
			if len(val) > 0 {
				if val[0] == '"' && len(val) > 1 && val[1] != '"' {
					return true
				}
				if val[0] == '[' {
					inner := strings.TrimSpace(val[1:])
					if len(inner) > 0 && inner[0] != ']' {
						return true
					}
				}
				if val[0] == '{' {
					inner := strings.TrimSpace(val[1:])
					if len(inner) > 0 && inner[0] != '}' {
						return true
					}
				}
			}
		}
		next := strings.Index(tail, target)
		if next == -1 {
			break
		}
		idx += len(target) + next
	}
	return false
}
