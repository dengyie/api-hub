package helper

import (
	"errors"
	"fmt"
	"net/http"
	"strings"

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

	// OpenAI chat.completions: role-only and empty deltas are structural.
	if strings.Contains(trimmed, `"choices"`) {
		if strings.Contains(trimmed, `"choices":null`) || strings.Contains(trimmed, `"choices": null`) ||
			strings.Contains(trimmed, `"choices":[]`) || strings.Contains(trimmed, `"choices": []`) {
			return false
		}
		if strings.Contains(trimmed, `"tool_calls"`) || strings.Contains(trimmed, `"function_call"`) {
			return true
		}
		return hasNonEmptyField(trimmed, "content") ||
			hasNonEmptyField(trimmed, "reasoning_content") ||
			hasNonEmptyField(trimmed, "reasoning") ||
			hasNonEmptyField(trimmed, "thinking") ||
			hasNonEmptyField(trimmed, "text") ||
			hasNonEmptyField(trimmed, "finish_reason") ||
			hasNonEmptyField(trimmed, "refusal") ||
			hasNonEmptyField(trimmed, "audio") ||
			hasNonEmptyField(trimmed, "annotations")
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
		return hasNonEmptyField(trimmed, "text") ||
			hasNonEmptyField(trimmed, "delta") ||
			hasNonEmptyField(trimmed, "content") ||
			hasNonEmptyField(trimmed, "reasoning_content") ||
			hasNonEmptyField(trimmed, "reasoning") ||
			hasNonEmptyField(trimmed, "thinking") ||
			hasNonEmptyField(trimmed, "refusal") ||
			hasNonEmptyField(trimmed, "stop_reason") ||
			hasNonEmptyField(trimmed, "finish_reason")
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

	// OpenAI chat.completions：role-only / 空 delta / 空 choices 都是结构帧。
	if strings.Contains(trimmed, `"choices"`) {
		if strings.Contains(trimmed, `"choices":null`) || strings.Contains(trimmed, `"choices": null`) ||
			strings.Contains(trimmed, `"choices":[]`) || strings.Contains(trimmed, `"choices": []`) {
			return true
		}
		if strings.Contains(trimmed, `"tool_calls"`) || strings.Contains(trimmed, `"function_call"`) {
			return false
		}
		return !hasNonEmptyField(trimmed, "content") &&
			!hasNonEmptyField(trimmed, "reasoning_content") &&
			!hasNonEmptyField(trimmed, "reasoning") &&
			!hasNonEmptyField(trimmed, "thinking") &&
			!hasNonEmptyField(trimmed, "text") &&
			!hasNonEmptyField(trimmed, "finish_reason") &&
			!hasNonEmptyField(trimmed, "refusal") &&
			!hasNonEmptyField(trimmed, "audio") &&
			!hasNonEmptyField(trimmed, "annotations")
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
		switch typedFrameName(trimmed) {
		case "message_start", "message_stop", "content_block_stop", "ping",
			"response.created", "response.in_progress":
			return true
		case "message_delta":
			// 收尾帧正常只带 stop_reason/usage；带正文载荷的不扣留。
			return !hasNonEmptyField(trimmed, "text") &&
				!hasNonEmptyField(trimmed, "thinking") &&
				!hasNonEmptyField(trimmed, "content")
		case "content_block_start", "response.output_item.added", "response.content_part.added":
			return !hasNonEmptyField(trimmed, "text") &&
				!hasNonEmptyField(trimmed, "content") &&
				!hasNonEmptyField(trimmed, "delta") &&
				!hasNonEmptyField(trimmed, "thinking") &&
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

// typedFrameName 取数据帧首个 "type" 字段的值；取不到返回空串。
func typedFrameName(data string) string {
	const key = `"type"`
	idx := strings.Index(data, key)
	if idx < 0 {
		return ""
	}
	tail := data[idx+len(key):]
	colon := strings.IndexByte(tail, ':')
	if colon < 0 {
		return ""
	}
	val := strings.TrimLeft(tail[colon+1:], " \t\r\n")
	if len(val) < 2 || val[0] != '"' {
		return ""
	}
	end := strings.IndexByte(val[1:], '"')
	if end < 0 {
		return ""
	}
	return val[1 : 1+end]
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
